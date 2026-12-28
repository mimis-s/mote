// Package actor 提供 Actor 逻辑引用和同一执行组内的同步调用上下文。
package actor

import "google.golang.org/protobuf/reflect/protoreflect"

// Ref 按值标识一个 Actor，创建引用不激活实例，也不绑定节点或连接。
type Ref struct {
	Kind string // Protobuf 服务全名。
	ID   int64  // 业务实例编号，同一角色的不同 Actor 可以共用编号。
}

// Valid 在入口校验逻辑身份。是否有权调用该实例由执行组决定。
func (r Ref) Valid() bool {
	return r.ID > 0 && protoreflect.FullName(r.Kind).IsValid()
}

// TypedRef 供强类型引用嵌入。K 的零值提供固定的服务全名，实例只保存编号。
type TypedRef[K interface{ ActorKind() string }] int64

// Ref 展开为可比较的通用引用。
func (r TypedRef[K]) Ref() Ref {
	var kind K
	return Ref{Kind: kind.ActorKind(), ID: int64(r)}
}
