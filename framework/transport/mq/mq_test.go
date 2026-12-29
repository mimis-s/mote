package mq

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/framework/event"
	"github.com/mimis-s/mote/framework/router"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// 只绑定本机随机端口，独立存储目录不会接触开发环境的 NATS。
func testServer(t *testing.T) string {
	t.Helper()
	exe, err := exec.LookPath("nats-server")
	if err != nil {
		t.Skip("集成测试需要 nats-server")
	}
	dir := t.TempDir()
	cmd := exec.Command(exe, "-js", "-a", "127.0.0.1", "-p", "-1", "-sd", dir, "--ports_file_dir", dir)
	must(t, cmd.Start())
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		files, _ := filepath.Glob(filepath.Join(dir, "*.ports"))
		if len(files) == 0 {
			continue
		}
		data, _ := os.ReadFile(files[0])
		var ports struct {
			Nats []string `json:"nats"` // 由 NATS 服务端分配的地址。
		}
		if json.Unmarshal(data, &ports) == nil && len(ports.Nats) > 0 {
			return ports.Nats[0]
		}
	}
	t.Fatal("等待 NATS 端口超时")
	return ""
}

type opened struct {
	event.GlobalEvent // 普通广播。
}
type settled struct {
	event.GlobalEvent `event:"MatchFinished"` // 稳定的协议名称。
	event.Reliable                            // 各逻辑服务各自处理。
	MatchID           int64                   // 选取公共组的编号。
}

func (e settled) EventActorID() int64 { return e.MatchID }

type notify struct {
	event.TargetedEvent // 普通定向消息。
}
type reward struct {
	event.TargetedEvent       // 只允许网关分发。
	event.Reliable            // 失败重试。
	Amount              int64 // 奖励值，负数模拟永久失败。
}

type result struct {
	id     int64     // 消息编号。
	self   actor.Ref // 最终接收者。
	caller actor.Ref // 进入 Player 的网关或全局事件入口。
	value  int64     // 业务值。
}
type receiver struct {
	out chan result // 收集本节点实际收到的消息。
}

func (a *receiver) record(c actor.Context, v int64) error {
	a.out <- result{event.ID(c), c.Self(), c.Caller(), v}
	return nil
}
func (a *receiver) open(c actor.Context, _ opened) error    { return a.record(c, 0) }
func (a *receiver) settle(c actor.Context, e settled) error { return a.record(c, e.MatchID) }
func (a *receiver) notice(c actor.Context, _ notify) error  { return a.record(c, 0) }
func (a *receiver) grant(c actor.Context, e reward) error {
	if e.Amount < 0 {
		return errors.New("拒绝负数奖励")
	}
	return a.record(c, e.Amount)
}

type service struct {
	name  string        // 逻辑服务名。
	role  actor.Role    // 执行组角色。
	kind  string        // 处理者类型。
	out   chan result   // 测试回执。
	scope *di.Container // 从测试作用域取发布函数。
}

func (s *service) Name() string { return s.name }
func (s *service) Register(scope *di.Container) error {
	s.scope = scope
	return scope.Add(di.ScopeProvide(actor.LimitSection("limits")))
}
func (s *service) Declare() (app.Declaration, error) {
	var subs []actor.Subscription[receiver]
	switch s.role {
	case actor.Public:
		subs = []actor.Subscription[receiver]{actor.On((*receiver).open), actor.On((*receiver).settle)}
	case actor.Player:
		subs = []actor.Subscription[receiver]{actor.On((*receiver).notice), actor.On((*receiver).grant)}
	}
	member := actor.Factory(s.kind, func(context.Context, int64, *struct{}) (*receiver, error) { return &receiver{s.out}, nil }, subs...)
	return actor.Declare(router.Balanced, actor.Definition{Role: s.role, Members: []actor.Member{member}})
}

func setup(t *testing.T, url string, mode app.Mode, enabled []string, dispatch GatewayDispatch) (*app.Application, *service, chan result) {
	t.Helper()
	out := make(chan result, 32)
	gate := &service{name: "gateway", kind: "Session", role: actor.Gateway, out: out}
	player := &service{name: "player", kind: "Bag", role: actor.Player, out: out}
	rank := &service{name: "rank", kind: "Rank", role: actor.Public, out: out}
	record := &service{name: "record", kind: "Record", role: actor.Public, out: out}
	b := app.NewBuilder().WithMode(mode).Add(di.Single[*actor.Runtime]()).AddService(rank, record, player, gate)
	if dispatch != nil {
		b.Add(di.Supply(dispatch))
	}
	if len(enabled) > 0 {
		b.WithServices(enabled...)
	}
	Register(b, Config{URL: url, Namespace: "mote.test", Replicas: 1, Workers: 1, Timeout: time.Second, Attempts: 2, RetryDelay: 25 * time.Millisecond})
	a, err := b.Build()
	must(t, err)
	t.Cleanup(func() { must(t, a.Stop(context.Background())) })
	if len(enabled) == 0 || enabled[0] == "gateway" {
		return a, gate, out
	}
	if enabled[0] == "player" {
		return a, player, out
	}
	return a, rank, out
}

func receive(t *testing.T, out chan result) result {
	t.Helper()
	select {
	case v := <-out:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("未收到事件")
		return result{}
	}
}

func resolve[T any](t *testing.T, s *service) T {
	t.Helper()
	v, err := di.Resolve[T](s.scope)
	must(t, err)
	return v
}

func TestEventContracts(t *testing.T) {
	newReceiver := func(context.Context, int64, *struct{}) (*receiver, error) { return new(receiver), nil }
	for _, role := range []actor.Role{actor.Gateway, actor.Public} {
		_, err := actor.Declare(router.Balanced, actor.Definition{Role: role, Members: []actor.Member{
			actor.Factory("Bad", newReceiver, actor.On((*receiver).grant)),
		}})
		if !errors.Is(err, actor.ErrForbidden) {
			t.Fatal(role, err)
		}
	}
	_, err := actor.Declare(router.Balanced, actor.Definition{Role: actor.Player, Members: []actor.Member{
		actor.Factory("Bag", newReceiver, actor.On((*receiver).grant)),
		actor.Factory("Hero", newReceiver, actor.On((*receiver).grant)),
	}})
	if !errors.Is(err, actor.ErrInvalidRequest) {
		t.Fatal("同一可靠事件无法确定唯一的处理者", err)
	}
	ctx := WithPublisher(context.Background(), func(_ context.Context, d event.Type, m event.Message) error {
		if d.Name != "MatchFinished" || !d.Reliable || m.ID != 123 || m.PlayerID != 0 {
			t.Fatal(d, m)
		}
		return nil
	})
	must(t, PublishGlobal(ctx, settled{MatchID: 42}, 123))
	for _, err := range []error{PublishGlobal(ctx, &opened{}, 1), PublishTargeted(ctx, 0, notify{}, 1), PublishGlobal(ctx, opened{}, 0), PublishGlobal(ctx, opened{}, 1, 2)} {
		if !errors.Is(err, event.ErrInvalid) {
			t.Fatal(err)
		}
	}
}

func TestNATSConsumerConflict(t *testing.T) {
	url := testServer(t)
	ctx := context.Background()
	nc, err := nats.Connect(url)
	must(t, err)
	defer nc.Close()
	js, err := jetstream.New(nc)
	must(t, err)
	a, _, _ := setup(t, url, app.Cluster, []string{"player"}, nil)
	must(t, a.Start(ctx))
	const filter = "mote.test.global.reliable.Older"
	consumer, err := js.CreateConsumer(ctx, "mote-test_GLOBAL", jetstream.ConsumerConfig{Durable: "service_rank", FilterSubject: filter, AckPolicy: jetstream.AckExplicitPolicy})
	must(t, err)
	b, _, _ := setup(t, url, app.Cluster, []string{"rank"}, nil)
	if err = b.Start(ctx); err == nil {
		t.Fatal("不应覆盖已有过滤条件")
	}
	info, err := consumer.Info(ctx)
	must(t, err)
	if info.Config.FilterSubject != filter {
		t.Fatal("已有订阅被修改")
	}
}

func TestNATSDelivery(t *testing.T) {
	url := testServer(t)
	a, s, out := setup(t, url, app.Standalone, nil, nil)
	ctx := context.Background()
	must(t, a.Start(ctx))
	pub := WithPublisher(ctx, resolve[event.Publisher](t, s))
	must(t, PublishGlobal(pub, opened{}, 11))
	seen := make(map[string]bool)
	for range 2 {
		got := receive(t, out)
		if got.id != 11 || got.self.ID != 1 {
			t.Fatal(got)
		}
		seen[got.self.Kind] = true
	}
	if !seen["Rank"] || !seen["Record"] {
		t.Fatal(seen)
	}
	const big = int64(1<<56 + 123)
	for range 2 {
		must(t, PublishGlobal(pub, settled{MatchID: big}, 12))
	}
	seen = make(map[string]bool)
	for range 2 {
		got := receive(t, out)
		if got.id != 12 || got.self.ID != big || got.value != big {
			t.Fatal(got)
		}
		seen[got.self.Kind] = true
	}
	if !seen["Rank"] || !seen["Record"] {
		t.Fatal(seen)
	}
	must(t, PublishTargeted(pub, big, notify{}, 13))
	if got := receive(t, out); got.id != 13 || got.self.ID != big || got.caller.Kind != "Session" {
		t.Fatal(got)
	}
	// 通过 Actor 上下文直接发布，接收时仍然经过该玩家唯一的网关邮箱。
	ref := actor.Ref{Kind: "Session", ID: big}
	r := resolve[*actor.Runtime](t, s)
	must(t, r.Run(ctx, actor.Request{Self: ref, Origin: ref, RequestID: 33}, func(_ any, c actor.Context) error {
		return PublishTargeted(c, big, reward{Amount: big}, 14)
	}))
	if got := receive(t, out); got.id != 14 || got.self.Kind != "Bag" || got.self.ID != big || got.value != big || got.caller != ref {
		t.Fatal(got)
	}
	must(t, PublishTargeted(pub, big, reward{Amount: -1}, 15))
	stats := resolve[Snapshot](t, s)
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end) && stats().Dead == 0; {
		time.Sleep(10 * time.Millisecond)
	}
	if v := stats(); v.Dead != 1 || v.Failed != 2 || v.Handled != 6 || v.Retried != 1 {
		t.Fatal(v)
	}
	nc, err := nats.Connect(url)
	must(t, err)
	defer nc.Close()
	js, err := jetstream.New(nc)
	must(t, err)
	stream, err := js.Stream(ctx, "mote-test_FAILED")
	must(t, err)
	raw, err := stream.GetLastMsgForSubject(ctx, "mote.test.failed.gateway")
	must(t, err)
	var failed failedMessage
	must(t, json.Unmarshal(raw.Data, &failed))
	var original event.Message
	must(t, json.Unmarshal(failed.Payload, &original))
	if original.ID != 15 || failed.Consumer != "gateway" {
		t.Fatal(original, failed)
	}
	must(t, a.Stop(ctx))
	if !errors.Is(PublishGlobal(pub, opened{}, 17), actor.ErrClosed) {
		t.Fatal("停服后仍然可发布")
	}
}

func TestNATSSharedConsumer(t *testing.T) {
	url := testServer(t)
	ctx := context.Background()
	a, s, one := setup(t, url, app.Cluster, []string{"rank"}, nil)
	b, _, two := setup(t, url, app.Cluster, []string{"rank"}, nil)
	must(t, a.Start(ctx))
	must(t, b.Start(ctx))
	pub := WithPublisher(ctx, resolve[event.Publisher](t, s))
	must(t, PublishGlobal(pub, opened{}, 21))
	if receive(t, one).id != 21 || receive(t, two).id != 21 {
		t.Fatal("普通广播未到达每个节点")
	}
	must(t, PublishGlobal(pub, settled{MatchID: 8}, 22))
	select {
	case <-one:
	case <-two:
	case <-time.After(5 * time.Second):
		t.Fatal("共享消费者未执行")
	}
	select {
	case <-one:
		t.Fatal("重复处理")
	case <-two:
		t.Fatal("重复处理")
	case <-time.After(150 * time.Millisecond):
	}
}

func TestNATSStopService(t *testing.T) {
	url := testServer(t)
	ctx := context.Background()
	a, s, out := setup(t, url, app.Standalone, nil, nil)
	must(t, a.Start(ctx))
	pub := WithPublisher(ctx, resolve[event.Publisher](t, s))
	must(t, a.StopService(ctx, "rank"))
	must(t, PublishGlobal(pub, settled{MatchID: 11}, 51))
	if got := receive(t, out); got.self.Kind != "Record" || got.id != 51 {
		t.Fatal(got)
	}
	// 排行服务恢复后从原来的持久消费者接管未完成的事件。
	b, _, next := setup(t, url, app.Cluster, []string{"rank"}, nil)
	must(t, b.Start(ctx))
	if got := receive(t, next); got.self.Kind != "Rank" || got.id != 51 {
		t.Fatal(got)
	}
}

func TestNATSGatewayOnly(t *testing.T) {
	url := testServer(t)
	ctx := context.Background()
	a, s, _ := setup(t, url, app.Cluster, []string{"player"}, nil)
	must(t, a.Start(ctx))
	pub := WithPublisher(ctx, resolve[event.Publisher](t, s))
	must(t, PublishTargeted(pub, 55, reward{Amount: 3}, 23))
	nc, err := nats.Connect(url)
	must(t, err)
	defer nc.Close()
	js, err := jetstream.New(nc)
	must(t, err)
	if _, err := js.Consumer(ctx, "mote-test_TARGET", "gateway"); !errors.Is(err, jetstream.ErrConsumerNotFound) {
		t.Fatal("Player 直接订阅了消息", err)
	}
	bad, _, _ := setup(t, url, app.Cluster, []string{"gateway"}, nil)
	if bad.Start(ctx) == nil {
		t.Fatal("集群缺少网关入口仍然启动")
	}
	calls := make(chan event.Message, 4)
	gate, _, _ := setup(t, url, app.Cluster, []string{"gateway"}, func(ctx context.Context, route actor.EventRoute, m event.Message) error {
		if route.Kind != "Bag" {
			return errors.New("订阅者不匹配")
		}
		calls <- m
		if len(calls) == 1 {
			return errors.New("第一次提交失败")
		}
		return nil
	})
	must(t, gate.Start(ctx))
	for end := time.Now().Add(5 * time.Second); len(calls) < 2 && time.Now().Before(end); {
		time.Sleep(10 * time.Millisecond)
	}
	if len(calls) != 2 {
		t.Fatal("未按原编号重投")
	}
	for range 2 {
		if m := <-calls; m.ID != 23 || m.PlayerID != 55 {
			t.Fatal(m)
		}
	}
}
