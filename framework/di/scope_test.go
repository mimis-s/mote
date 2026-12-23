package di_test

import (
	"context"
	"errors"
	"io"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mimis-s/mote/framework/di"
)

type probe struct{ log *closeLog }

func (p *probe) Constructor(log *closeLog)   { p.log = log }
func (p *probe) Name() string                { return "probe" }
func (p *probe) Init(context.Context) error  { panic("容器不应初始化组件") }
func (p *probe) Start(context.Context) error { panic("容器不应启动组件") }
func (p *probe) Stop(context.Context) error  { panic("容器不应停止组件") }
func (p *probe) Close() error {
	p.log.events = append(p.log.events, "probe.close")
	return nil
}

type factory[T any] func() (T, error)

func (f factory[T]) Constructor() (T, error) { return f() }

func supplyProbe(p *probe) factory[*probe] {
	return func() (*probe, error) { return p, nil }
}

func checkEvents(t *testing.T, got []string, want ...string) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("执行顺序为 %v，期望 %v", got, want)
	}
}

type named interface{ Name() string }

type closeLog struct{ events []string }
type connection struct{ log *closeLog }

func (c *connection) Constructor(log *closeLog) { c.log = log }
func (c *connection) Close() error {
	c.log.events = append(c.log.events, "connection.close")
	return nil
}

type session struct{ conn *connection }

func (s *session) Constructor(c *connection) { s.conn = c }
func (s *session) Close() error {
	s.conn.log.events = append(s.conn.log.events, "session.close")
	return nil
}

type cursor struct{ session *session }

func (c *cursor) Constructor(s *session) { c.session = s }
func (c *cursor) Close() error {
	c.session.conn.log.events = append(c.session.conn.log.events, "cursor.close")
	return io.ErrClosedPipe
}

func TestCloserOwnership(t *testing.T) {
	ctx := context.Background()
	log := &closeLog{}
	node := di.NewNode()
	player := node.Service("player")
	register(t, node, di.Supply(log), di.Bind[io.Closer, *connection](), di.Single[*connection]())
	register(t, player, di.Scoped[*session](), di.Transient[*cursor]())
	register(t, node.Service("borrowed"), di.Supply(&connection{log: log}))
	if err := node.Build(); err != nil {
		t.Fatal(err)
	}
	failure := errors.New("查询失败")
	err := di.Use(ctx, player, func(*cursor) error { return failure })
	if !errors.Is(err, failure) || !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("未保留业务和关闭错误：%v", err)
	}
	checkEvents(t, log.events, "cursor.close")
	if err := player.Close(); err != nil {
		t.Fatal(err)
	}
	checkEvents(t, log.events, "cursor.close", "session.close")
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	checkEvents(t, log.events, "cursor.close", "session.close", "connection.close")
}

type failedStore struct{}

func (*failedStore) Constructor(*session) error { return io.ErrUnexpectedEOF }

func TestCloserReleasedOnBuildFailure(t *testing.T) {
	log := &closeLog{}
	node := di.NewNode()
	register(t, node, di.Supply(log), di.SingleProvide(factory[*connection](func() (*connection, error) {
		return &connection{log: log}, nil
	})))
	register(t, node.Service("player"), di.Scoped[*failedStore](), di.Scoped[*session]())
	if err := node.Build(); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("构造错误丢失：%v", err)
	}
	checkEvents(t, log.events, "session.close", "connection.close")
}

func TestConstructorPanicClosesEarlierFactoryResults(t *testing.T) {
	log := &closeLog{}
	node := di.NewNode()
	register(t, node,
		di.Provide(factory[*connection](func() (*connection, error) {
			return &connection{log: log}, nil
		})),
		di.Provide(factory[int](func() (int, error) { panic("构造异常") })),
	)
	if err := node.Build(); err == nil || !strings.Contains(err.Error(), "构造异常") {
		t.Fatalf("应报告构造异常，得到 %v", err)
	}
	checkEvents(t, log.events, "connection.close")
}

func TestStandaloneObjectLifetime(t *testing.T) {
	node := di.NewNode()
	log := &closeLog{}
	register(t, node, di.Supply(log), di.Single[*probe]())
	service := node.Service("player")
	register(t, service, di.Scoped[*connection](), di.Transient[*probe]())
	if err := node.Build(); err != nil {
		t.Fatal(err)
	}
	if err := di.Use(context.Background(), service, func(*probe) error { return nil }); err != nil {
		t.Fatal(err)
	}
	checkEvents(t, log.events, "probe.close")
	for i := 0; i < 2; i++ {
		if err := node.Close(); err != nil {
			t.Fatal(err)
		}
	}
	checkEvents(t, log.events, "probe.close", "connection.close", "probe.close")
	if _, err := di.Resolve[*probe](node); err == nil {
		t.Fatal("关闭后不能再解析对象")
	}
	if err := node.Build(); err == nil {
		t.Fatal("关闭后不能重新构建")
	}
	if err := di.Use(context.Background(), service, func(*probe) error { return nil }); err == nil {
		t.Fatal("关闭后不能再使用一次性对象")
	}
}

type blockingInjection struct{ entered, leave chan struct{} }

func (b *blockingInjection) Constructor(*connection) { close(b.entered); <-b.leave }

func TestQuiesceWaitsForInject(t *testing.T) {
	node := di.NewNode()
	log := &closeLog{}
	register(t, node, di.Supply(log), di.Single[*connection]())
	if err := node.Build(); err != nil {
		t.Fatal(err)
	}
	target := &blockingInjection{make(chan struct{}), make(chan struct{})}
	done := make(chan error, 1)
	go func() { done <- di.Inject(node, target) }()
	select {
	case <-target.entered:
	case err := <-done:
		t.Fatalf("提前退出：%v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("注入超时")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := node.Quiesce(ctx)
	close(target.leave)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("应等待注入完成：%v", err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	checkEvents(t, log.events)
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	checkEvents(t, log.events, "connection.close")
}

func TestConcurrentResolveAndClose(t *testing.T) {
	node := di.NewNode()
	service := node.Service("player")
	cfg := &config{}
	register(t, node, di.Supply(cfg))
	if err := node.Build(); err != nil {
		t.Fatal(err)
	}
	var ready, done sync.WaitGroup
	for i := 0; i < 8; i++ {
		ready.Add(1)
		done.Add(1)
		go func() {
			defer done.Done()
			v, err := di.Resolve[*config](service)
			if err != nil || v != cfg {
				t.Errorf("继承失败：%v", err)
			}
			ready.Done()
			for j := 0; j < 10000; j++ {
				v, err := di.Resolve[*config](service)
				if err != nil {
					return
				}
				if v != cfg {
					t.Error("解析结果发生变化")
					return
				}
			}
		}()
	}
	ready.Wait()
	if err := service.Close(); err != nil {
		t.Fatal(err)
	}
	done.Wait()
	if _, err := di.Resolve[*config](service); err == nil {
		t.Fatal("服务关闭后不应回退至节点")
	}
	if resolve[*config](t, node) != cfg {
		t.Fatal("节点应保持可用")
	}
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
}
