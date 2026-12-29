// Package event 定义事件标记和跨节点消息。传输连接及订阅由 MQ 组件持有。
package event

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"sync"
)

// 事件使用值嵌入，标记不占用消息字段。
type LocalEvent struct{}
type GlobalEvent struct{}
type TargetedEvent struct{}
type Reliable struct{}

func (LocalEvent) eventScope()    {}
func (GlobalEvent) eventScope()   {}
func (TargetedEvent) eventScope() {}
func (LocalEvent) local()         {}
func (GlobalEvent) global()       {}
func (TargetedEvent) targeted()   {}

type Value interface{ eventScope() }
type Local interface {
	Value
	local()
}
type Global interface {
	Value
	global()
}
type Targeted interface {
	Value
	targeted()
}

type Scope string

const (
	LocalScope    Scope = "local"
	GlobalScope   Scope = "global"
	TargetedScope Scope = "target"
)

// Type 由事件的 Go 类型推导。Name 是跨进程契约，重命名时可在作用域标记上指定 event 标签。
type Type struct {
	Name     string       // 默认使用结构体名称。
	Scope    Scope        // 本地、全局或定向。
	Reliable bool         // 可靠消息需要持久化并等待处理确认。
	GoType   reflect.Type // 仅在进程内校验同名冲突。
}

var (
	ErrInvalid = errors.New("event: invalid event")
	token      = regexp.MustCompile("^[a-zA-Z_][a-zA-Z0-9_]*$")
	types      sync.Map // 只缓存类型描述，不持有处理器、应用或实例。
)

// Describe 仅首次遇到事件类型时检查标记和标签。
func Describe[E Value]() (Type, error) {
	t := reflect.TypeFor[E]()
	if v, ok := types.Load(t); ok {
		return v.(Type), nil
	}
	bad := func() (Type, error) { return Type{}, fmt.Errorf("%w: %v", ErrInvalid, t) }
	if t.Kind() != reflect.Struct {
		return bad()
	}
	d := Type{Name: t.Name(), GoType: t}
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if !f.Anonymous {
			continue
		}
		switch f.Type {
		case reflect.TypeFor[LocalEvent]():
			d.Scope = LocalScope
		case reflect.TypeFor[GlobalEvent]():
			d.Scope = GlobalScope
		case reflect.TypeFor[TargetedEvent]():
			d.Scope = TargetedScope
		case reflect.TypeFor[Reliable]():
			d.Reliable = true
			continue
		case reflect.TypeFor[*Reliable]():
			return bad()
		default:
			continue
		}
		if name, ok := f.Tag.Lookup("event"); ok {
			d.Name = name
		}
	}
	if d.Scope == "" || d.Scope == LocalScope && d.Reliable || d.Scope != LocalScope && !token.MatchString(d.Name) {
		return bad()
	}
	types.Store(t, d)
	return d, nil
}

// Message 是跨网络的 JSON 信封。PlayerID 为零代表全局事件。
type Message struct {
	ID       int64           `json:"id"`                  // 同一次业务投递的重试必须复用该编号。
	Name     string          `json:"name"`                // 与 Subject 的末段一致。
	PlayerID int64           `json:"player_id,omitempty"` // 玩家业务编号，独立于实际网关节点。
	Data     json.RawMessage `json:"data"`                // 原始 JSON 对象，避免经过浮点数中转。
}

// Validate 在收发两端校验信封和路由，避免错误的玩家编号或空载荷进入网关。
func (m Message) Validate(d Type) error {
	if m.ID <= 0 || m.Name != d.Name || !token.MatchString(m.Name) || len(m.Data) == 0 || m.Data[0] != '{' {
		return ErrInvalid
	}
	switch d.Scope {
	case GlobalScope:
		if m.PlayerID != 0 {
			return ErrInvalid
		}
	case TargetedScope:
		if m.PlayerID <= 0 {
			return ErrInvalid
		}
	default:
		return ErrInvalid
	}
	return nil
}

// Publisher 只提供发送能力，业务无法通过它访问 MQ 的订阅接口。
type Publisher func(context.Context, Type, Message) error

// PublisherKey 让 Actor 和 MQ 在标准上下文中共享发布能力，不传递 Actor 执行权。
type PublisherKey struct{}

type idKey struct{}

// WithID 在消息进入执行组时保留原始事件编号，供业务幂等提交使用。
func WithID(ctx context.Context, id int64) context.Context {
	return context.WithValue(ctx, idKey{}, id)
}
func ID(ctx context.Context) int64 { id, _ := ctx.Value(idKey{}).(int64); return id }

// Encode 和 Decode 共用一种 JSON 对象格式，信封由传输层负责。
func Encode[E Value](v E) (json.RawMessage, error) {
	data, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	if len(data) == 0 || data[0] != '{' {
		return nil, ErrInvalid
	}
	return data, nil
}

func Decode[E Value](data json.RawMessage) (E, error) {
	var v E
	if len(data) == 0 || data[0] != '{' {
		return v, ErrInvalid
	}
	err := json.Unmarshal(data, &v)
	return v, err
}
