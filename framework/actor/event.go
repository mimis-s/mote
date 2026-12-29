package actor

import (
	"fmt"
	"reflect"

	"github.com/mimis-s/mote/framework/event"
)

// LocalEvent 嵌入本地事件结构体。发布和订阅都使用值，引用字段由业务保证只读。
type LocalEvent = event.LocalEvent

// Subscription 约束工厂的订阅者类型，同一个工厂可以订阅多种事件。
type Subscription[T any] struct {
	binding eventBinding // 未绑定实例的方法，事件参数保留具体类型。
}

type eventBinding struct {
	remote event.Type   // 非本地事件的静态描述。
	decode decoder      // 仅用于跨进程事件。
	event  reflect.Type // 本地事件的具体值类型。
	method any          // 注册时适配为同组调用签名。
}

type subscriber struct {
	kind   string // 由所属工厂提供，实例编号取自当前组。
	method any    // 方法的事件类型与索引键一致。
}

// eventTable 只在本机装配时写入，同一执行组类型的所有实例共享。
type eventTable map[reflect.Type][]subscriber

// On 接收未绑定实例的方法表达式，例如 actor.On((*TaskActor).OnItemAdded)。
func On[T any, E event.Value](handler func(*T, Context, E) error) Subscription[T] {
	if handler == nil {
		return Subscription[T]{}
	}
	desc, err := event.Describe[E]()
	if err != nil {
		return Subscription[T]{}
	}
	if desc.Scope != event.LocalScope {
		return Subscription[T]{binding: eventBinding{event: desc.GoType, remote: desc, decode: decodeEvent(handler)}}
	}
	method := func(dst *T, c Context, event E) (struct{}, error) {
		return struct{}{}, handler(dst, c, event)
	}
	invoke := func(c Context, target Ref, event E) error {
		_, err := call(c, target, method, event, nil, true)
		return err
	}
	return Subscription[T]{binding: eventBinding{event: reflect.TypeFor[E](), method: invoke}}
}

func (m Member) validateEvents() error {
	for i, b := range m.events {
		if b.event == nil || b.event.Kind() != reflect.Struct || (b.method == nil && b.decode == nil) {
			return fmt.Errorf("actor: invalid subscription for %s: %w", m.kind, ErrInvalidRequest)
		}
		for _, prev := range m.events[:i] {
			if prev.event == b.event {
				return fmt.Errorf("actor: duplicate subscription %s for %s: %w", b.event, m.kind, ErrInvalidRequest)
			}
		}
	}
	return nil
}

// Publish 按成员声明顺序同步通知同组订阅者。嵌套发布立即执行，遇到首个错误即返回。
func Publish[E event.Local](c Context, event E) error {
	if !c.claim() {
		return ErrInactive
	}
	g := c.exec.group
	id := c.exec.current().self.ID
	c.release()
	if err := c.Err(); err != nil {
		return err
	}
	typ := reflect.TypeFor[E]()
	if typ.Kind() != reflect.Struct {
		return ErrInvalidRequest
	}
	if g == nil {
		return nil
	}
	for _, sub := range g.events[typ] {
		invoke := sub.method.(func(Context, Ref, E) error)
		if err := invoke(c, Ref{Kind: sub.kind, ID: id}, event); err != nil {
			return err
		}
	}
	return nil
}
