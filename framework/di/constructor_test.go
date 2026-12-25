package di_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"

	"github.com/mimis-s/mote/framework/di"
)

type cache struct {
	cfg *config // 缓存构造时注入的配置。
}

func (c *cache) Constructor(cfg *config) { c.cfg = cfg }

type localStore struct {
	cache  *cache    // 首个形参接收的缓存实例。
	reader io.Reader // 第二个形参接收的读取接口。
}

func (s *localStore) Constructor(c *cache, r io.Reader) error {
	s.cache, s.reader = c, r
	return nil
}

type query struct {
	store *localStore // 通过依赖结构体注入的存储实例。
}

func (q *query) Constructor(d struct {
	Store *localStore // 匿名依赖结构体中需要按类型注入的存储实例。
}) {
	q.store = d.Store
}

func TestDirectRegistration(t *testing.T) {
	ctx := context.Background()
	node := di.NewNode()
	player, world := node.Service("player"), node.Service("world")
	register(t, node, di.Single[*config](), di.Single[*strings.Reader](), di.Bind[io.Reader, *strings.Reader]())
	register(t, player, di.Transient[*query](), di.Scoped[*localStore](), di.Scoped[*cache]())
	register(t, world, di.Scoped[*cache]())
	if err := node.Build(); err != nil {
		t.Fatal(err)
	}
	a, b := resolve[*cache](t, player), resolve[*cache](t, world)
	store := resolve[*localStore](t, player)
	if a == b || a.cfg != b.cfg || a.cfg != resolve[*config](t, node) ||
		store.cache != a || store.reader != resolve[*strings.Reader](t, node) {
		t.Fatal("节点共享配置，服务独享缓存，接口与实现应复用同一个实例")
	}
	var previous *query
	for i := 0; i < 2; i++ {
		if err := di.Use(ctx, player, func(q *query) error {
			if q == previous || q.store != store {
				t.Fatal("每次查询应创建新接收者并复用存储")
			}
			previous = q
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestFactoryLifetimesAcceptPlainObjects(t *testing.T) {
	node := di.NewNode()
	scope := node.Service("player")
	register(t, node, di.SingleProvide(configConstructor{}))
	register(t, scope, di.ScopeProvide(&storeConstructor{}), di.TransientProvide(playerConstructor{}))
	if err := node.Build(); err != nil {
		t.Fatal(err)
	}
	shared := resolve[*store](t, scope)
	if shared.cfg != resolve[*config](t, node) {
		t.Fatal("普通工厂应复用节点实例")
	}
	ctx := context.Background()
	if err := di.Use(ctx, scope, func(p *player) error {
		if p.store != shared {
			t.Fatal("一次性普通对象应使用当前服务的存储")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
}

type valueCtor struct{}

func (valueCtor) Constructor() {}

func TestDirectSignatureChecks(t *testing.T) {
	for _, tc := range []struct {
		name string      // 无效构造器场景的名称。
		p    di.Provider // 用于触发构造器校验的注册声明。
		want string      // 校验错误中应包含的提示。
	}{
		{"接口", di.Single[io.Reader](), "pointer to a struct"},
		{"值接收者", di.Single[*valueCtor](), "pointer receiver"},
		{"误传工厂类型", di.Single[*storeConstructor](), "return nothing or error"},
		{"缺失参数", di.Single[*cache](), "argument 1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := di.NewNode()
			register(t, node, di.Provide(neverCalled[struct{}, int]{}), tc.p)
			if err := node.Build(); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("期望包含 %q，得到 %v", tc.want, err)
			}
		})
	}
}

type external struct {
	id     int       // 调用方设置的对象编号，注入后应保持不变。
	cfg    *config   // 从目标作用域注入的配置。
	reader io.Reader // 通过接口注入的读取器。
	closed bool      // 记录容器是否误关了外部对象。
}

func (v *external) Constructor(cfg *config, reader io.Reader) error {
	v.cfg, v.reader = cfg, reader
	return nil
}
func (v *external) Close() error { v.closed = true; return nil }

type grouped struct {
	cfg *config // 通过依赖结构体接收的作用域配置。
}

func (g *grouped) Constructor(deps storeDeps) { g.cfg = deps.Config }

func TestInjectExternalOwnershipAndScopes(t *testing.T) {
	node := di.NewNode()
	player := node.Service("player")
	world := node.Service("world")
	common, local := &config{"node"}, &config{"player"}
	reader := strings.NewReader("abc")
	register(t, node, di.Supply(common), di.Supply(reader), di.Bind[io.Reader, *strings.Reader]())
	register(t, player, di.Supply(local))
	if err := di.Inject(node, &external{}); err == nil {
		t.Fatal("构建前不能注入")
	}
	if err := node.Build(); err != nil {
		t.Fatal(err)
	}
	a, b := &external{id: 1}, &external{id: 2}
	for _, target := range []*external{a, b} {
		if err := di.Inject(player, target); err != nil {
			t.Fatal(err)
		}
		if target.cfg != local || target.reader != reader {
			t.Fatal("服务覆盖和接口别名解析错误")
		}
	}
	if err := di.Inject(world, b); err != nil {
		t.Fatal(err)
	}
	if a.id != 1 || b.id != 2 || a.cfg != local || b.cfg != common {
		t.Fatal("不应缓存接收者或跨服务复用注入计划")
	}
	var group grouped
	if err := di.Inject(player, &group); err != nil || group.cfg != local {
		t.Fatalf("结构体参数注入失败：%v", err)
	}
	if _, err := di.Resolve[*external](player); err == nil {
		t.Fatal("外部对象不应被登记")
	}
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	if a.closed || b.closed {
		t.Fatal("外部对象不应由容器释放")
	}
	if err := di.Inject(world, b); err == nil {
		t.Fatal("关闭后不能注入")
	}
}

type failsInjection struct {
	err error // 构造时返回的错误，留空时模拟异常。
}

func (v *failsInjection) Constructor() error {
	if v.err == nil {
		panic("注入异常")
	}
	return v.err
}

type needsTransient struct{}

func (*needsTransient) Constructor(*cache) { panic("禁止注入一次性对象") }

func TestInjectErrors(t *testing.T) {
	node := di.NewNode()
	register(t, node, di.Supply(&config{}), di.Transient[*cache]())
	if err := node.Build(); err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	target := &external{}
	for _, tc := range []struct {
		target any    // 用于验证注入失败行为的目标对象。
		want   string // 注入错误中应包含的提示。
	}{
		{nil, "non-nil"}, {(*external)(nil), "non-nil"}, {external{}, "pointer"},
		{&config{}, "no Constructor"}, {&valueCtor{}, "pointer receiver"},
		{&storeConstructor{}, "return nothing or error"},
		{target, "no provider for io.Reader"}, {&needsTransient{}, "transient"},
		{&failsInjection{}, "注入异常"},
	} {
		if err := di.Inject(node, tc.target); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%T 预期错误包含 %q，得到 %v", tc.target, tc.want, err)
		}
	}
	if target.cfg != nil {
		t.Fatal("缺少依赖时不能调用构造方法")
	}
	if err := di.Inject(node, &failsInjection{io.ErrUnexpectedEOF}); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("未保留原始错误：%v", err)
	}
}

type wide struct {
	first *config // 超过常用形参数量时收到的首个配置参数。
	last  *config // 用于检查参数顺序的最后一个配置参数。
}

func (w *wide) Constructor(first, _, _, _, _, _, _, _, last *config) { w.first, w.last = first, last }

type decorated struct {
	base *decorated // 由 Parent 参数提供的节点原始实例。
}

func (v *decorated) Constructor(parent di.Parent[*decorated]) { v.base = parent.Value }

func TestPreparedArguments(t *testing.T) {
	node := di.NewNode()
	service := node.Service("player")
	cfg, base := &config{}, &decorated{}
	register(t, node, di.Supply(cfg), di.Supply(base))
	register(t, service, di.Transient[*wide](), di.Transient[*decorated]())
	if err := node.Build(); err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	ctx := context.Background()
	if err := di.Use(ctx, service, func(v *wide) error {
		if v.first != cfg || v.last != cfg {
			t.Fatal("超过八个参数时丢失依赖")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := di.Use(ctx, service, func(v *decorated) error {
		if v.base != base {
			t.Fatal("一次性对象应解析节点的同类型依赖")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var target decorated
	if err := di.Inject(service, &target); err != nil || target.base != base {
		t.Fatalf("外部对象应解析节点的同类型依赖：%v", err)
	}
}

func TestConcurrentPreparedConstructors(t *testing.T) {
	node := di.NewNode()
	cfg := &config{}
	register(t, node, di.Supply(cfg), di.Transient[*grouped](), di.TransientProvide(&readConfig{}))
	if err := node.Build(); err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 64; j++ {
				var target grouped
				if err := di.Inject(node, &target); err != nil || target.cfg != cfg {
					t.Errorf("并发注入失败：%v", err)
					return
				}
				if err := di.Use(context.Background(), node, func(g *grouped) error {
					if g.cfg != cfg {
						return fmt.Errorf("结构体参数未正确绑定")
					}
					g.cfg = nil
					return nil
				}); err != nil {
					t.Error(err)
					return
				}
				if err := di.Use(context.Background(), node, func(s *store) error {
					if s.cfg != cfg {
						return fmt.Errorf("工厂参数未正确绑定")
					}
					return nil
				}); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
}

type readConfig struct{}

func (*readConfig) Constructor(d storeDeps) (*store, error) { return &store{cfg: d.Config}, nil }
