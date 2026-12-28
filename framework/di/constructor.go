package di

import (
	"fmt"
	"reflect"
)

// Inject 调用外部结构体指针的 Constructor。每次调用都注入，不登记或释放目标。
// 调用方负责目标的并发安全，并在所属作用域关闭前停止使用注入的依赖。
func Inject(c *Container, target any) error {
	receiver := reflect.ValueOf(target)
	if c == nil || isNil(receiver) {
		return fmt.Errorf("di: Inject requires a container and a non-nil target")
	}
	view, err := c.beginUse()
	if err != nil {
		return err
	}
	defer c.endUse()

	plan, err := view.injection(receiver.Type())
	if err != nil {
		return fmt.Errorf("di: %s: %w", c.name, err)
	}
	if _, err := plan.call(receiver); err != nil {
		return fmt.Errorf("di: %s: %w", c.name, err)
	}
	return nil
}

// 每个作用域分别缓存，避免服务间复用被覆盖的依赖。缓存中不保存外部对象。
func (s *snapshot) injection(t reflect.Type) (*constructor, error) {
	if v, ok := s.injections.Load(t); ok {
		return v.(*constructor), nil
	}
	_, b, err := parseImplementation(t)
	if err != nil {
		return nil, err
	}
	if !b.method.IsValid() {
		return nil, fmt.Errorf("%v has no Constructor method", t)
	}
	plan, err := b.prepare(s, t)
	if err != nil {
		return nil, err
	}
	v, _ := s.injections.LoadOrStore(t, &plan)
	return v.(*constructor), nil
}

// 依赖排序与实际注入共用同一份参数清单，避免两处解析规则不一致。
type binding struct {
	value     reflect.Value  // 已校验的外部实例，构建时直接写入快照。
	method    reflect.Value  // 工厂上已绑定的构造方法，或直接注册类型的未绑定方法。
	impl      reflect.Type   // 直接注册或外部注入时的接收者类型。
	group     reflect.Type   // 按字段注入的单个结构体参数类型，普通形参模式下为 nil。
	inputs    []reflect.Type // 按形参或结构体字段顺序排列的依赖类型。
	parentArg reflect.Type   // 已校验的 Parent 参数类型，排序时跳过这条节点依赖。
	alias     bool           // 标记接口别名，构建时复用目标条目。
	lifetime  lifetime       // 从注册声明继承的生命周期，用于校验依赖和安排构造。
}

func (p Provider) parse() (reflect.Type, binding, error) {
	if p.impl != nil {
		return parseImplementation(p.impl)
	}
	if p.iface != nil {
		if p.iface.Kind() != reflect.Interface {
			return nil, binding{}, fmt.Errorf("Bind requires an interface, got %v", p.iface)
		}
		if !p.target.Implements(p.iface) {
			return nil, binding{}, fmt.Errorf("%v does not implement %v", p.target, p.iface)
		}
		// 别名也参与依赖排序，确保先构建目标并检测跨接口的循环依赖。
		return p.iface, binding{alias: true, inputs: []reflect.Type{p.target}}, nil
	}
	if p.value.IsValid() {
		if isNil(p.value) {
			return nil, binding{}, fmt.Errorf("nil value for %v", p.value.Type())
		}
		return p.value.Type(), binding{value: p.value}, nil
	}
	if isNil(p.ctor) {
		return nil, binding{}, fmt.Errorf("nil constructor")
	}
	method := p.ctor.MethodByName("Constructor")
	if !method.IsValid() {
		return nil, binding{}, fmt.Errorf("%v has no Constructor method", p.ctor.Type())
	}
	fn := method.Type()
	if fn.IsVariadic() || fn.NumOut() != 2 || fn.Out(1) != reflect.TypeFor[error]() {
		return nil, binding{}, fmt.Errorf("%v.Constructor must have fixed parameters and return (T, error), got %v", p.ctor.Type(), fn)
	}

	b := binding{method: method}
	err := b.parseInputs(fn, 0, fn.Out(0))
	return fn.Out(0), b, err
}

// 直接登记类型时，只缓存未绑定的方法，避免在校验阶段分配或复用接收者。
func parseImplementation(t reflect.Type) (reflect.Type, binding, error) {
	if t.Kind() != reflect.Pointer || t.Elem().Kind() != reflect.Struct {
		return nil, binding{}, fmt.Errorf("expected a pointer to a struct, got %v", t)
	}
	b := binding{impl: t}
	method, ok := t.MethodByName("Constructor")
	if !ok {
		return t, b, nil
	}
	if _, valueReceiver := t.Elem().MethodByName("Constructor"); valueReceiver {
		return nil, binding{}, fmt.Errorf("%v.Constructor requires a pointer receiver", t)
	}
	fn := method.Type
	if fn.IsVariadic() || fn.NumOut() > 1 || (fn.NumOut() == 1 && fn.Out(0) != reflect.TypeFor[error]()) {
		return nil, binding{}, fmt.Errorf("%v.Constructor must have fixed parameters and return nothing or error", t)
	}
	b.method = method.Func
	err := b.parseInputs(fn, 1, t)
	return t, b, err
}

func (b *binding) parseInputs(fn reflect.Type, offset int, output reflect.Type) error {
	if fn.NumIn()-offset == 1 && fn.In(offset).Kind() == reflect.Struct && !isParent(fn.In(offset)) && !isOptional(fn.In(offset)) {
		// 保留单个依赖结构体的字段注入。多形参中的结构体按完整类型匹配。
		b.group = fn.In(offset)
		for i := 0; i < b.group.NumField(); i++ {
			field := b.group.Field(i)
			if !field.IsExported() {
				return fmt.Errorf("unexported dependency %v.%s for %v", b.group, field.Name, output)
			}
			b.inputs = append(b.inputs, field.Type)
		}
	} else {
		for i := offset; i < fn.NumIn(); i++ {
			b.inputs = append(b.inputs, fn.In(i))
		}
	}
	return nil
}

// constructor 只保存方法和已解析的参数。接收者由每次调用单独提供。
type constructor struct {
	name   string          // 由作用域名和注册类型组成的对象名称，用于错误定位和生命周期交接。
	target reflect.Type    // 构造或注入的目标类型。
	direct bool            // 调用构造方法时是否需要显式传入实例接收者。
	method reflect.Value   // 要调用的 Constructor，直接注册的类型可省略该方法。
	args   []reflect.Value // 已绑定的依赖实参，不含每次调用单独提供的接收者。
}

// prepare 在声明作用域绑定共享依赖。一次性对象复用参数，不复用实例。
func (b binding) prepare(view *snapshot, target reflect.Type) (constructor, error) {
	plan := constructor{target: target, direct: b.impl != nil, method: b.method}
	args := make([]reflect.Value, len(b.inputs))
	for i, t := range b.inputs {
		source, key := view, t
		if isParent(t) {
			key = t.Field(0).Type
			if view.parent == nil || key != target {
				return constructor{}, fmt.Errorf("%v: invalid parent dependency %v", target, t)
			}
			source = view.parent
		} else if isOptional(t) {
			key = t.Field(0).Type
		}
		dep := source.lookup(key)
		if dep.transient != nil {
			return constructor{}, fmt.Errorf("%v cannot inject transient %v, use di.Use", target, key)
		}
		if dep.value == nil {
			if isOptional(t) {
				args[i] = reflect.Zero(t)
				continue
			}
			return constructor{}, fmt.Errorf("%v Constructor argument %d: no provider for %v", target, i+1, key)
		}
		arg := reflect.ValueOf(dep.value)
		if key != t {
			args[i] = reflect.New(t).Elem()
			args[i].Field(0).Set(arg)
		} else {
			args[i] = arg
		}
	}
	if b.group != nil {
		deps := reflect.New(b.group).Elem()
		for i, arg := range args {
			deps.Field(i).Set(arg)
		}
		args = []reflect.Value{deps}
	}
	plan.args = args
	return plan, nil
}

func (p *constructor) construct() (any, error) {
	var receiver reflect.Value
	if p.direct {
		receiver = reflect.New(p.target.Elem())
	}
	return p.call(receiver)
}

func (p *constructor) call(receiver reflect.Value) (value any, err error) {
	defer func() {
		if cause := recover(); cause != nil {
			err = fmt.Errorf("construct %v panic: %v", p.target, cause)
		}
	}()
	if !p.method.IsValid() {
		return receiver.Interface(), nil
	}

	args := p.args
	// 直接注册的方法需要把接收者放在首位。常用的八个形参使用栈上缓冲，
	// 超出时再分配切片，避免并发修改已缓存的参数。
	var buf [9]reflect.Value
	if p.direct {
		n := len(p.args) + 1
		if n <= len(buf) {
			args = buf[:n]
		} else {
			args = make([]reflect.Value, n)
		}
		args[0] = receiver
		copy(args[1:], p.args)
	}
	out := p.method.Call(args)
	if len(out) > 0 && !out[len(out)-1].IsNil() {
		return nil, fmt.Errorf("construct %v: %w", p.target, out[len(out)-1].Interface().(error))
	}
	if p.direct {
		return receiver.Interface(), nil
	}
	if isNil(out[0]) {
		return nil, fmt.Errorf("constructor returned nil for %v", p.target)
	}
	return out[0].Interface(), nil
}

// 排除嵌入 Parent 的依赖结构体，避免把整个结构体误当成父级参数。
func isParent(t reflect.Type) bool {
	return t.Kind() == reflect.Struct && t.NumField() == 1 && !t.Field(0).Anonymous &&
		t.Implements(reflect.TypeFor[interface{ diParent() }]())
}

func isOptional(t reflect.Type) bool {
	return t.Kind() == reflect.Struct && t.NumField() == 1 && !t.Field(0).Anonymous &&
		t.Implements(reflect.TypeFor[interface{ diOptional() }]())
}

func isNil(v reflect.Value) bool {
	if v.Kind() == reflect.Interface {
		v = v.Elem()
	}
	switch v.Kind() {
	case reflect.Invalid:
		return true
	case reflect.Chan, reflect.Func, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	}
	return false
}
