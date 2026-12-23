package di

import (
	"fmt"
	"reflect"
)

// 依赖排序与实际注入共用同一份参数清单，避免两处解析规则不一致。
type binding struct {
	value     reflect.Value
	method    reflect.Value
	group     reflect.Type
	inputs    []reflect.Type
	parentArg reflect.Type
	alias     bool
}

func (p Provider) parse() (reflect.Type, binding, error) {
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
	if fn.NumIn() == 1 && fn.In(0).Kind() == reflect.Struct && !isParent(fn.In(0)) {
		// 保留单个依赖结构体的字段注入。多形参中的结构体按完整类型匹配。
		b.group = fn.In(0)
		for i := 0; i < b.group.NumField(); i++ {
			field := b.group.Field(i)
			if !field.IsExported() {
				return nil, binding{}, fmt.Errorf("unexported dependency %v.%s for %v", b.group, field.Name, fn.Out(0))
			}
			b.inputs = append(b.inputs, field.Type)
		}
	} else {
		for i := 0; i < fn.NumIn(); i++ {
			b.inputs = append(b.inputs, fn.In(i))
		}
	}
	return fn.Out(0), b, nil
}

func (b binding) create(local, parent instances) (reflect.Value, error) {
	if b.alias {
		return local.lookup(b.inputs[0], parent), nil
	}
	if b.value.IsValid() {
		return b.value, nil
	}
	args := make([]reflect.Value, len(b.inputs))
	for i, t := range b.inputs {
		if t == b.parentArg {
			// Parent 只在调用构造器时包装节点实例，不作为独立绑定写入缓存。
			args[i] = reflect.New(t).Elem()
			args[i].Field(0).Set(parent[t.Field(0).Type])
		} else {
			args[i] = local.lookup(t, parent)
		}
	}
	if b.group != nil {
		deps := reflect.New(b.group).Elem()
		for i, arg := range args {
			deps.Field(i).Set(arg)
		}
		args = []reflect.Value{deps}
	}
	out := b.method.Call(args)
	if !out[1].IsNil() {
		return reflect.Value{}, out[1].Interface().(error)
	}
	return out[0], nil
}
