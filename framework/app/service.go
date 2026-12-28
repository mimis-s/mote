package app

import (
	"context"
	"fmt"
	"reflect"
	"strings"

	"github.com/mimis-s/mote/framework/di"
)

// Directory 是节点可选的服务目录。发布完整的可用服务列表，空列表撤下本节点。
// Lost 只在永久失去节点身份时报告错误，正常停服不发送。
type Directory interface {
	PublishServices(context.Context, []string) error
	Lost() <-chan error
}

// Service 声明一组可以独立部署和停止的组件。
// Name 应保持稳定。Register 只登记依赖，资源的创建和启停交给 DI 和应用。
type Service interface {
	Name() string
	Register(scope *di.Container) error
}

// Declarer 是服务可选的静态声明入口。每次 Build 调用一次，不应创建资源。
type Declarer interface {
	Declare() (Declaration, error)
}

// Declaration 将所有节点需要的元数据与仅本地启用时需要的装配函数分开。
type Declaration struct {
	Metadata any                       // 只读的服务描述，不包含本地资源。
	Register func(*di.Container) error // 在该服务的 Register 之后执行。
}

// Declarations 按 AddService 顺序提供本次构建的声明，供节点级组件建立只读索引。
type Declarations struct {
	items []serviceMetadata // 只保留静态描述，不持有装配函数。
}

type serviceMetadata struct {
	name  string // 经过校验的逻辑服务名。
	value any    // 服务提供的静态信息。
}

// Range 跳过普通服务，首次出错时停止。
func (d Declarations) Range(visit func(string, any) error) error {
	for _, item := range d.items {
		if err := visit(item.name, item.value); err != nil {
			return fmt.Errorf("app: declaration %q: %w", item.name, err)
		}
	}
	return nil
}

// AddService 追加可用服务。选中的服务按追加顺序登记和启动。
func (b *Builder) AddService(services ...Service) *Builder {
	b.services = append(b.services, services...)
	return b
}

// WithServices 替换当前节点启用的服务清单。单点默认全部启用，集群必须明确选择。
func (b *Builder) WithServices(names ...string) *Builder {
	// 区分未配置清单和显式传入空清单，并隔离调用方后续修改。
	b.selected = append([]string{}, names...)
	return b
}

func (b *Builder) registerServices(a *Application) error {
	if len(b.selected) == 0 && (b.mode == Cluster || b.selected != nil) {
		return fmt.Errorf("app: service selection is empty")
	}

	// 先校验全部声明与选择，再执行任何服务的 Register。
	names := make([]string, len(b.services))
	enabled := make(map[string]bool, len(b.services))
	for i, service := range b.services {
		if nilService(service) {
			return fmt.Errorf("app: nil service at index %d", i)
		}
		name, err := serviceName(service, i)
		if err != nil {
			return err
		}
		if name == "" || strings.TrimSpace(name) != name || strings.Contains(name, ",") {
			return fmt.Errorf("app: invalid service name %q", name)
		}
		if _, exists := enabled[name]; exists {
			return fmt.Errorf("app: duplicate service %q", name)
		}
		names[i] = name
		enabled[name] = b.selected == nil
	}
	for _, name := range b.selected {
		selected, exists := enabled[name]
		if !exists {
			return fmt.Errorf("app: unknown service %q", name)
		}
		if selected {
			return fmt.Errorf("app: duplicate service selection %q", name)
		}
		enabled[name] = true
	}

	// 先收集所有声明，再为启用的服务创建作用域。
	var all Declarations
	registrations := make([]func(*di.Container) error, len(names))
	for i, service := range b.services {
		d, ok := service.(Declarer)
		if !ok {
			continue
		}
		decl, err := declareService(d)
		if err != nil {
			return fmt.Errorf("app: declare service %q: %w", names[i], err)
		}
		all.items = append(all.items, serviceMetadata{names[i], decl.Metadata})
		if enabled[names[i]] {
			registrations[i] = decl.Register
		}
	}
	if len(all.items) > 0 {
		if err := a.node.Add(di.Supply(all)); err != nil {
			return err
		}
	}
	for i, name := range names {
		if !enabled[name] {
			continue
		}
		if err := registerService(b.services[i], registrations[i], a.node.Service(name)); err != nil {
			return fmt.Errorf("app: register service %q: %w", name, err)
		}
		a.services = append(a.services, name)
	}
	return nil
}

// 和组件启停一样，把业务声明中的异常转换成可定位的构建错误。
func serviceName(service Service, index int) (name string, err error) {
	defer func() {
		if cause := recover(); cause != nil {
			err = fmt.Errorf("app: service at index %d: Name panic: %v", index, cause)
		}
	}()
	return service.Name(), nil
}

func declareService(service Declarer) (decl Declaration, err error) {
	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("Declare panic: %v", v)
		}
	}()
	return service.Declare()
}

func registerService(service Service, bind func(*di.Container) error, scope *di.Container) (err error) {
	defer func() {
		if cause := recover(); cause != nil {
			err = fmt.Errorf("Register panic: %v", cause)
		}
	}()
	if err := service.Register(scope); err != nil || bind == nil {
		return err
	}
	return bind(scope)
}

// 在构建阶段识别接口中携带的空指针等空值，避免调用其 Name 方法。
func nilService(service Service) bool {
	v := reflect.ValueOf(service)
	switch v.Kind() {
	case reflect.Invalid:
		return true
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan:
		return v.IsNil()
	default:
		return false
	}
}
