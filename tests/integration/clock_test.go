package integration

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/clock"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/framework/transport/mq"
	"github.com/mimis-s/mote/internal/testkit"
	"github.com/nats-io/nats.go"
	"github.com/redis/go-redis/v9"
)

func TestClockBroadcast(t *testing.T) {
	url := testkit.NATS(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	client := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
	t.Cleanup(func() { _ = client.Close() })
	store, err := clock.NewRedisStore(client, "clocktest")
	must(t, err)
	must(t, store.Initialize(ctx))
	start := func(namespace string, admin bool, poll time.Duration) *clock.Cluster {
		t.Helper()
		c, err := clock.NewCluster(store, clock.Options{AllowChanges: admin, PollInterval: poll})
		must(t, err)
		b := app.NewBuilder().Add(di.Single[*actor.Runtime]())
		// 故意先登记时钟，验证依赖排序保证 MQ 先启动、后关闭。
		c.Register(b)
		mq.Register(b, mq.Config{URL: url, Namespace: namespace, Replicas: 1})
		a, err := b.Build()
		must(t, err)
		t.Cleanup(func() { must(t, a.Stop(context.Background())) })
		must(t, a.Start(ctx))
		return c
	}
	// 将轮询设得比测试期限长，确保两个读者都必须靠广播唤醒。
	admin := start("mote.clocktest", true, time.Minute)
	first := start("mote.clocktest", false, time.Minute)
	second := start("mote.clocktest", false, time.Minute)
	isolated := start("mote.other", false, time.Minute)
	fallback := start("mote.offline", false, 100*time.Millisecond)
	must(t, admin.Pause(ctx, 1))
	want := admin.Snapshot()
	wait := func(c *clock.Cluster) {
		t.Helper()
		for c.Snapshot() != want {
			select {
			case <-ctx.Done():
				t.Fatalf("时钟未同步，当前版本 %d", c.Snapshot().Revision)
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
	wait(first)
	wait(second)
	wait(fallback)
	if isolated.Snapshot().Revision != 1 {
		t.Fatal("通知串到其他命名空间")
	}
	// 发布不存在的版本。接收端只按 Redis 的真实版本更新，不能采纳消息中的版本。
	nc, err := nats.Connect(url)
	must(t, err)
	defer nc.Close()
	for _, rev := range []string{"bad", "0", "1", "999"} {
		must(t, nc.Publish("mote.other.clock.revision", []byte(rev)))
	}
	must(t, nc.FlushWithContext(ctx))
	wait(isolated)
	if first.Clock().Rate() != clock.NormalRate {
		t.Fatal("提前应用了尚未生效的暂停计划")
	}
}
