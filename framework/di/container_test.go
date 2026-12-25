package di_test

import (
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/mimis-s/mote/framework/di"
)

type config struct {
	name string // 用于区分配置实例的名称。
}
type store struct {
	cfg *config // 存储层使用的共享配置。
}
type player struct {
	store *store // 玩家对象依赖的存储实例。
}

type storeDeps struct {
	Config *config // 由容器按字段注入的配置。
}
type storeConstructor struct {
	calls int   // 构造方法的执行次数，用于验证实例复用。
	err   error // 模拟存储构造失败时返回的错误。
}

func (c *storeConstructor) Constructor(d storeDeps) (*store, error) {
	c.calls++
	if c.err != nil {
		return nil, c.err
	}
	return &store{d.Config}, nil
}

type playerConstructor struct{}

func (playerConstructor) Constructor(s *store, cfg *config) (*player, error) {
	if s.cfg != cfg {
		return nil, errors.New("配置实例不一致")
	}
	return &player{s}, nil
}

func TestBuildReusesDependencies(t *testing.T) {
	node := di.NewNode()
	cfg := &config{name: "local"}
	ctor := &storeConstructor{}
	err := node.Add(
		di.Provide(playerConstructor{}),
		di.Provide(ctor),
		di.Supply(cfg),
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := di.Resolve[*store](node); err == nil || ctor.calls != 0 {
		t.Fatal("resolved dependency before Build")
	}
	for i := 0; i < 2; i++ {
		if err := node.Build(); err != nil {
			t.Fatal(err)
		}
	}
	p, err := di.Resolve[*player](node)
	if err != nil {
		t.Fatal(err)
	}
	s, err := di.Resolve[*store](node)
	if err != nil {
		t.Fatal(err)
	}
	if ctor.calls != 1 || p.store != s || s.cfg != cfg {
		t.Fatal("expected one shared store with the original config")
	}
	if err := node.Add(di.Supply(42)); err == nil {
		t.Fatal("accepted registration after Build")
	}
}

func TestSupplyUsesDeclaredInterfaceType(t *testing.T) {
	node := di.NewNode()
	r := strings.NewReader("hello")
	if err := node.Add(di.Supply[io.Reader](r)); err != nil {
		t.Fatal(err)
	}
	if err := node.Build(); err != nil {
		t.Fatal(err)
	}
	if got, err := di.Resolve[io.Reader](node); err != nil || got != r {
		t.Fatalf("Resolve[io.Reader] = %v, %v", got, err)
	}
	if _, err := di.Resolve[*strings.Reader](node); err == nil {
		t.Fatal("unexpected implicit registration of the concrete type")
	}
}

// 无效依赖图必须在调用任何构造器之前被拒绝。
type neverCalled[D, T any] struct{}

func (neverCalled[D, T]) Constructor(D) (T, error) {
	panic("不应调用构造器")
}

func TestInvalidGraphRunsNoConstructors(t *testing.T) {
	type needsString struct {
		Text string // 构造器需要的字符串依赖。
	}
	type needsBool struct {
		Flag bool // 用于触发缺失依赖错误的布尔字段。
	}
	type hidden struct {
		value int // 验证容器拒绝注入未导出字段。
	}
	var nilCtor di.Constructor[storeDeps, *store]
	for _, tc := range []struct {
		name     string      // 无效依赖图场景的名称。
		provider di.Provider // 用于构造无效依赖图的注册声明。
		want     string      // 构建错误中应包含的提示。
	}{
		{"missing", di.Provide(neverCalled[needsBool, string]{}), "needsBool.Flag: no provider for bool"},
		{"cycle", di.Provide(neverCalled[needsString, string]{}), "dependency cycle"},
		{"duplicate", di.Supply(float64(0)), "duplicate provider"},
		{"nil constructor", di.Provide(nilCtor), "nil constructor"},
		{"typed nil", di.Provide((*storeConstructor)(nil)), "nil constructor"},
		{"missing argument", di.Provide(neverCalled[int, string]{}), "argument 1: no provider for int"},
		{"bare function", di.Provide(func() int { return 0 }), "no Constructor method"},
		{"incorrect return", di.Provide(wrongReturn{}), "return (T, error)"},
		{"variadic", di.Provide(variadic{}), "fixed parameters"},
		{"missing second argument", di.Provide(twoInputs[string, float64, int]{}), "argument 2: no provider for int"},
		{"cycle in second argument", di.Provide(twoInputs[string, float64, string]{}), "argument 2: dependency cycle"},
		{"unexported", di.Provide(neverCalled[hidden, string]{}), "unexported dependency"},
		{"nil interface value", di.Supply[io.Reader]((*strings.Reader)(nil)), "nil value"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := di.NewNode()
			if err := node.Add(
				di.Provide(neverCalled[struct{}, float64]{}),
				tc.provider,
			); err != nil {
				t.Fatal(err)
			}
			if err := node.Build(); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Build error = %v, want %q", err, tc.want)
			}
		})
	}
}

type wrongReturn struct{}

func (wrongReturn) Constructor() (int, bool) { panic("不应调用构造器") }

type variadic struct{}

func (variadic) Constructor(...string) (int, error) { panic("不应调用构造器") }

type twoInputs[T, A, B any] struct{}

func (twoInputs[T, A, B]) Constructor(A, B) (T, error) { panic("不应调用构造器") }

type configConstructor struct{}

func (configConstructor) Constructor() (*config, error) {
	return &config{name: "local"}, nil
}

type nameConstructor struct{}

func (nameConstructor) Constructor(cfg *config) (string, error) {
	return cfg.name, nil
}

func TestSinglePointerArgument(t *testing.T) {
	node := di.NewNode()
	if err := node.Add(di.Provide(nameConstructor{}), di.Provide(configConstructor{})); err != nil {
		t.Fatal(err)
	}
	if err := node.Build(); err != nil {
		t.Fatal(err)
	}
	if got, err := di.Resolve[string](node); err != nil || got != "local" {
		t.Fatalf("Resolve[string] = %q, %v", got, err)
	}
}

type reportConstructor struct {
	err error // 多参数构造器返回的预设错误。
}

func (c reportConstructor) Constructor(cfg *config, r io.Reader, d storeDeps, same *config) (string, error) {
	if cfg != same || cfg != d.Config || r == nil {
		return "", errors.New("参数实例不一致")
	}
	return cfg.name, c.err
}

func TestMultipleArguments(t *testing.T) {
	for _, failure := range []error{nil, errors.New("构造失败")} {
		node := di.NewNode()
		cfg := &config{name: "local"}
		if err := node.Add(
			di.Provide(reportConstructor{err: failure}),
			di.Supply(storeDeps{Config: cfg}),
			di.Supply[io.Reader](strings.NewReader("hello")),
			di.Supply(cfg),
		); err != nil {
			t.Fatal(err)
		}
		if err := node.Build(); !errors.Is(err, failure) {
			t.Fatalf("Build() = %v, want %v", err, failure)
		}
		if failure == nil {
			if got, err := di.Resolve[string](node); err != nil || got != cfg.name {
				t.Fatalf("Resolve[string] = %q, %v", got, err)
			}
		}
	}
}

func TestFailedBuildDoesNotPublishInstances(t *testing.T) {
	failure := errors.New("unavailable")
	node := di.NewNode()
	if err := node.Add(
		di.Supply(&config{}),
		di.Provide(&storeConstructor{err: failure}),
	); err != nil {
		t.Fatal(err)
	}
	if err := node.Build(); !errors.Is(err, failure) {
		t.Fatalf("Build error = %v", err)
	}
	if _, err := di.Resolve[*config](node); err == nil {
		t.Fatal("published a partial build")
	}
}

type readerConstructor struct {
	reader io.Reader // 工厂以接口类型返回的读取器。
}

func (c readerConstructor) Constructor(struct{}) (io.Reader, error) {
	return c.reader, nil
}

func TestInterfaceResult(t *testing.T) {
	node := di.NewNode()
	r := strings.NewReader("hello")
	var ctor di.Constructor[struct{}, io.Reader] = readerConstructor{r}
	if err := node.Add(di.Provide(ctor)); err != nil {
		t.Fatal(err)
	}
	if err := node.Build(); err != nil {
		t.Fatal(err)
	}
	if got, err := di.Resolve[io.Reader](node); err != nil || got != r {
		t.Fatalf("Resolve[io.Reader] = %v, %v", got, err)
	}
}

func TestNilResult(t *testing.T) {
	node := di.NewNode()
	if err := node.Add(di.Provide(readerConstructor{(*strings.Reader)(nil)})); err != nil {
		t.Fatal(err)
	}
	if err := node.Build(); err == nil {
		t.Fatal("accepted nil result")
	}
}

type textConstructor struct {
	calls int // 记录构造方法被调用的次数。
}

func (c *textConstructor) Constructor() (*strings.Reader, error) {
	c.calls++
	return strings.NewReader("mote"), nil
}

type readerDeps struct {
	Reader io.Reader // 由容器按接口类型注入的读取器。
}
type consumer struct {
	reader io.Reader // 消费者实际收到的读取器实例。
}
type consumerConstructor struct{}

func (consumerConstructor) Constructor(d readerDeps) (*consumer, error) {
	return &consumer{reader: d.Reader}, nil
}

func TestBindReusesInstance(t *testing.T) {
	node := di.NewNode()
	ctor := &textConstructor{}
	if err := node.Add(
		di.Provide(consumerConstructor{}),
		di.Bind[io.Reader, *strings.Reader](),
		di.Bind[io.Seeker, *strings.Reader](),
		di.Provide(ctor),
	); err != nil {
		t.Fatal(err)
	}
	if err := node.Build(); err != nil {
		t.Fatal(err)
	}
	concrete, err := di.Resolve[*strings.Reader](node)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := di.Resolve[io.Reader](node)
	if err != nil {
		t.Fatal(err)
	}
	seeker, err := di.Resolve[io.Seeker](node)
	if err != nil {
		t.Fatal(err)
	}
	c, err := di.Resolve[*consumer](node)
	if err != nil {
		t.Fatal(err)
	}
	if ctor.calls != 1 || reader != concrete || seeker != concrete || c.reader != concrete {
		t.Fatal("接口、具体类型和注入字段必须复用同一实例")
	}
}

type readConstructor struct{}

func (readConstructor) Constructor(r io.Reader, s io.Seeker) (string, error) {
	if _, err := s.Seek(1, io.SeekStart); err != nil {
		return "", err
	}
	data, err := io.ReadAll(r)
	return string(data), err
}

func TestBindInterfaceChain(t *testing.T) {
	node := di.NewNode()
	if err := node.Add(
		di.Provide(readConstructor{}),
		di.Bind[io.Reader, io.ReadSeeker](),
		di.Bind[io.Seeker, io.ReadSeeker](),
		di.Supply[io.ReadSeeker](strings.NewReader("mote")),
	); err != nil {
		t.Fatal(err)
	}
	if err := node.Build(); err != nil {
		t.Fatal(err)
	}
	if got, err := di.Resolve[string](node); err != nil || got != "ote" {
		t.Fatalf("通过两个接口操作同一实例，得到 %q, %v", got, err)
	}
}

type circularReader struct{}

func (circularReader) Constructor(io.Reader) (*strings.Reader, error) {
	panic("构建前应当识别出循环依赖")
}

func TestInvalidBind(t *testing.T) {
	bind := di.Bind[io.Reader, *strings.Reader]()
	for _, tc := range []struct {
		name      string        // 接口绑定校验场景的名称。
		providers []di.Provider // 构造接口绑定场景所需的注册声明。
		want      string        // 构建错误中应包含的提示。
	}{
		{"非接口", []di.Provider{di.Bind[int, int]()}, "requires an interface"},
		{"未实现接口", []di.Provider{di.Bind[io.Reader, string]()}, "does not implement"},
		{"未注册目标", []di.Provider{bind}, "no provider for *strings.Reader"},
		{"重复绑定", []di.Provider{bind, bind}, "duplicate provider"},
		{"接口已注册", []di.Provider{bind, di.Supply[io.Reader](strings.NewReader(""))}, "duplicate provider"},
		{"循环依赖", []di.Provider{bind, di.Provide(circularReader{})}, "dependency cycle"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := di.NewNode()
			if err := node.Add(di.Provide(neverCalled[struct{}, int]{})); err != nil {
				t.Fatal(err)
			}
			if err := node.Add(tc.providers...); err != nil {
				t.Fatal(err)
			}
			if err := node.Build(); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Build() = %v，期望包含 %q", err, tc.want)
			}
		})
	}
}

func ExampleContainer() {
	node := di.NewNode()
	if err := node.Add(
		di.Provide(playerConstructor{}),
		di.Provide(configConstructor{}),
		di.Provide(&storeConstructor{}),
	); err != nil {
		panic(err)
	}
	if err := node.Build(); err != nil {
		panic(err)
	}
	p, err := di.Resolve[*player](node)
	if err != nil {
		panic(err)
	}
	fmt.Println(p.store.cfg.name)
	// Output: local
}
