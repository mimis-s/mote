package integration

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/event"
	"github.com/mimis-s/mote/framework/registry"
	"github.com/mimis-s/mote/framework/router"
	"github.com/mimis-s/mote/framework/transport/mq"
	"github.com/mimis-s/mote/framework/transport/rpc"
	"github.com/mimis-s/mote/framework/uid"
	"github.com/mimis-s/mote/internal/testkit"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	crashExit       = 42
	recoveryEventID = int64(1<<56 + 7)
)

// TestCrashProcess 只在隔离子进程内运行。故障点直接退出，跳过停服、注销和 ACK。
func TestCrashProcess(t *testing.T) {
	role := os.Getenv("MOTE_TEST_CRASH_ROLE")
	crash := func() { os.Exit(crashExit) }
	var opts nodeOptions
	switch role {
	case "player":
		opts = nodeOptions{playerOnly: true, afterPublish: crash}
	case "audit":
		opts.beforeAck = crash
	default:
		t.Skip("仅由故障恢复用例启动")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	a, scope, _ := node(t, app.Cluster, os.Getenv("MOTE_TEST_CHILD_NATS"), os.Getenv("MOTE_TEST_CHILD_REDIS"), opts)
	must(t, a.Start(ctx))
	if role == "audit" {
		pub := mq.WithPublisher(ctx, resolve[event.Publisher](t, scope))
		must(t, mq.PublishGlobal(pub, consumed{PID: os.Getpid(), Remaining: 8}, recoveryEventID))
	}
	<-ctx.Done()
	t.Fatal("未触发预期故障", role)
}

func startCrashNode(t *testing.T, ctx context.Context, url, addr, role string) (int, func()) {
	t.Helper()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCrashProcess$")
	cmd.Env = append(os.Environ(), "MOTE_TEST_CHILD_NATS="+url, "MOTE_TEST_CHILD_REDIS="+addr, "MOTE_TEST_CRASH_ROLE="+role)
	cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
	must(t, cmd.Start())
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	return cmd.Process.Pid, func() {
		t.Helper()
		var exit *exec.ExitError
		if err := cmd.Wait(); !errors.As(err, &exit) || exit.ExitCode() != crashExit {
			t.Fatalf("%s 没有在指定故障点退出: %v", role, err)
		}
	}
}

func waitRecovery(t *testing.T, ctx context.Context, stage string, ready func() bool) {
	t.Helper()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for !ready() {
		select {
		case <-ctx.Done():
			t.Fatalf("等待%s超时: %v", stage, ctx.Err())
		case <-tick.C:
		}
	}
}

func TestClusterRecoveryPlayer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	url, addr := testkit.NATS(t), miniredis.RunT(t).Addr()
	a, scope, out := node(t, app.Cluster, url, addr, nodeOptions{})
	must(t, a.Start(ctx))
	defer func() { must(t, a.Stop(context.Background())) }()
	reg := resolve[*registry.Registry](t, scope)
	rt := resolve[*actor.Runtime](t, scope)
	pid, crashed := startCrashNode(t, ctx, url, addr, "player")
	old := waitPlayer(t, ctx, reg, 1)[0]
	_, err := consumeItem(ctx, rt)
	crashed()
	if status.Code(err) != codes.Unavailable || rpc.StageOf(err) != rpc.Unknown || rpc.CanReroute(err) {
		t.Fatalf("回包丢失应返回结果未知且禁止换节点重试: %v", err)
	}
	// 事件证明写操作确实执行过。不能因为调用方没收到响应就重新执行。
	expectConsumed(t, ctx, out, pid, 8)
	waitPlayer(t, ctx, reg, 0)
	if _, err = consumeItem(ctx, rt); !errors.Is(err, router.ErrUnavailable) {
		t.Fatalf("过期节点仍可被选中: %v", err)
	}

	pid, stop := startPlayer(t, ctx, url, addr)
	next := waitPlayer(t, ctx, reg, 1)[0]
	if next.InstanceID == old.InstanceID || next.Generation <= old.Generation {
		t.Fatalf("节点身份未换代: %+v -> %+v", old, next)
	}
	// 复用原 Gateway、Session 和调用入口。新进程从测试初值开始，只接收新请求。
	got, err := consumeItem(ctx, rt)
	must(t, err)
	if got != 8 {
		t.Fatalf("新节点首次调用余额 %d，预期 8", got)
	}
	expectConsumed(t, ctx, out, pid, 8)
	stop()
}

func TestClusterRecoveryConsumer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	url, addr := testkit.NATS(t), miniredis.RunT(t).Addr()
	pid, crashed := startCrashNode(t, ctx, url, addr, "audit")
	crashed()

	// 直接核对 JetStream 的确认进度，避免把处理函数返回当作服务端已确认。
	nc, err := nats.Connect(url)
	must(t, err)
	defer nc.Close()
	js, err := jetstream.New(nc)
	must(t, err)
	consumer, err := js.Consumer(ctx, "mote-default_GLOBAL", "service_audit")
	must(t, err)
	before, err := consumer.Info(ctx)
	must(t, err)
	if before.NumAckPending != 1 || before.AckFloor.Stream != 0 || before.Delivered.Stream == 0 {
		t.Fatalf("宕机时应有一条未确认消息: %+v", before)
	}
	a, scope, out := node(t, app.Cluster, url, addr, nodeOptions{})
	must(t, a.Start(ctx))
	defer func() { must(t, a.Stop(context.Background())) }()
	if id := expectConsumed(t, ctx, out, pid, 8); id != recoveryEventID {
		t.Fatalf("重投时事件编号变为 %d", id)
	}
	waitRecovery(t, ctx, "接管节点确认原消息", func() bool {
		info, err := consumer.Info(ctx)
		must(t, err)
		return info.NumAckPending == 0 && info.AckFloor.Stream == before.Delivered.Stream
	})
	if s := resolve[mq.Snapshot](t, scope)(); s.Retried != 1 || s.Handled != 1 || s.Dead != 0 || s.Failed != 0 {
		t.Fatalf("接管节点的重投统计异常: %+v", s)
	}
}

func TestClusterRecoveryRegistry(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	redis := miniredis.RunT(t)
	url, addr := testkit.NATS(t), redis.Addr()
	a, scope, _ := node(t, app.Cluster, url, addr, nodeOptions{})
	must(t, a.Start(ctx))
	defer a.Stop(context.Background())
	reg := resolve[*registry.Registry](t, scope)
	old, err := reg.Self()
	must(t, err)
	redis.Close()
	waitRecovery(t, ctx, "注册中心断连触发续租失败", func() bool { return reg.Stats().ConsecutiveRenewErrors > 0 })
	fault := reg.Stats()
	must(t, redis.Restart())
	waitRecovery(t, ctx, "恢复续租和目录同步", func() bool {
		s := reg.Stats()
		return s.Renewals > fault.Renewals && s.ConsecutiveRenewErrors == 0 && s.FullSyncs > fault.FullSyncs
	})
	current, err := reg.Self()
	must(t, err)
	id, err := uid.New()
	must(t, err)
	if current.InstanceID != old.InstanceID || current.Generation != old.Generation || id.MachineID() != old.MachineID || !a.IsReady() {
		t.Fatalf("短暂断连后身份或就绪状态异常: %+v", reg.Stats())
	}

	// 持续不可用时必须由应用自行停服，不能由测试主动 Stop 造成假阳性。
	redis.Close()
	waitRecovery(t, ctx, "租约失效后应用自动停服", func() bool {
		_, err := uid.New()
		return !a.IsReady() && errors.Is(err, uid.ErrNotReady) && reg.Stats().DiscoveryState == "closed"
	})
	if s := reg.Stats(); s.LeaseValid || s.LeaseLosses != 1 || s.PublishedServices != 0 {
		t.Fatalf("过期租约未撤销: %+v", s)
	}
	if err := a.Stop(ctx); !errors.Is(err, registry.ErrLost) {
		t.Fatalf("应用未报告租约丢失: %v", err)
	}

	// 原节点不能恢复发号权。注册中心恢复后，由重新启动的应用获取新身份。
	must(t, redis.Restart())
	replacement, nextScope, _ := node(t, app.Cluster, url, addr, nodeOptions{})
	must(t, replacement.Start(ctx))
	defer func() { must(t, replacement.Stop(context.Background())) }()
	next, err := resolve[*registry.Registry](t, nextScope).Self()
	must(t, err)
	fresh, err := uid.New()
	must(t, err)
	if next.InstanceID == old.InstanceID || next.Generation <= old.Generation || fresh.MachineID() != next.MachineID || !replacement.IsReady() {
		t.Fatalf("重启后未取得新身份: %+v -> %+v", old, next)
	}
}
