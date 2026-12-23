package di_test

import (
	"io"
	"strings"
	"testing"

	"github.com/mimis-s/mote/framework/di"
)

type textConstructor struct{ calls int }

func (c *textConstructor) Constructor() (*strings.Reader, error) {
	c.calls++
	return strings.NewReader("mote"), nil
}

type readerDeps struct{ Reader io.Reader }
type consumer struct{ reader io.Reader }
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
		name      string
		providers []di.Provider
		want      string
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
