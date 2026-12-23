package di_test

import (
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/mimis-s/mote/framework/di"
)

type config struct{ name string }
type store struct{ cfg *config }
type player struct{ store *store }

type storeDeps struct{ Config *config }
type storeConstructor struct {
	calls int
	err   error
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
	type needsString struct{ Text string }
	type needsBool struct{ Flag bool }
	type hidden struct{ value int }
	var nilCtor di.Constructor[storeDeps, *store]
	for _, tc := range []struct {
		name     string
		provider di.Provider
		want     string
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

type reportConstructor struct{ err error }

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

type readerConstructor struct{ reader io.Reader }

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
