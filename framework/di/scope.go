package di

import (
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"
	"sync"
)

// Owner 可接管有明确生命周期的对象。普通 Provide、外部实例和接口别名不参与。
// Take 返回 true 或 Open 返回非空释放函数时，由接管方负责清理，容器不再调用 Close。
type Owner interface {
	Take(scope *Container, name string, value any) bool
	Open(ctx context.Context, name string, value any) (release func() error, err error)
}

type object struct {
	name    string // 包含作用域和注册类型的对象名称。
	value   any    // 容器负责释放的实例，移交给 Owner 后置空。
	managed bool   // 是否允许 Owner 接管该实例的生命周期。
}

// 每个容器只记录自己构造的对象。节点锁保护整棵树的使用计数和关闭标志。
type scopeState struct {
	owned     []object        // 本地构造的共享对象，按构造顺序记录、逆序释放。
	mu        sync.Mutex      // 仅使用根节点的锁，协调各作用域的接管、使用和关闭。
	owner     Owner           // 接管共享组件并为一次性组件执行启停的对象。
	ready     <-chan struct{} // 已接管的作用域等待此通道关闭后才允许 Inject 和 Use。
	users     int             // 当前作用域尚未结束的 Inject 和 Use 调用数，包含清理阶段。
	idle      chan struct{}   // 停服时按需创建，最后一个使用者退出时关闭。
	attaching bool            // 节点正在移交对象所有权时阻止并发关闭。
	once      sync.Once       // 保证多次 Close 只执行一次资源释放。
	closeErr  error           // 首次释放资源的结果，供后续 Close 复用。
}

func (c *Container) root() *Container {
	if c.parent != nil {
		return c.parent
	}
	return c
}

// 节点先于子服务。对服务调用时只包含服务自身。
func (c *Container) scopes() []*Container {
	return append([]*Container{c}, c.services...)
}

// Attach 在构建后按依赖顺序交接对象。就绪前禁止创建一次性对象。
func (c *Container) Attach(owner Owner, ready <-chan struct{}) error {
	if c == nil || c.parent != nil || c.current.Load() == nil || owner == nil || ready == nil {
		return fmt.Errorf("di: Attach requires a built node, owner and readiness signal")
	}
	c.mu.Lock()
	scopes := c.scopes()
	for _, scope := range scopes {
		if scope.current.Load() == closedSnapshot || scope.users != 0 || scope.owner != nil {
			c.mu.Unlock()
			return fmt.Errorf("di: %s already in use or closing", scope.name)
		}
	}
	for _, scope := range scopes {
		scope.owner, scope.ready = owner, ready
	}
	c.attaching = true
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		c.attaching = false
		c.mu.Unlock()
	}()
	for _, scope := range scopes {
		for i, o := range scope.owned {
			if o.managed && owner.Take(scope, o.name, o.value) {
				scope.owned[i].value = nil
			}
		}
	}
	return nil
}

// Use 为一次回调创建独立对象，回调结束后自动清理。回调不得保留实例。
// 回调返回错误时合并清理错误，发生 panic 时清理完成后继续传播 panic。
func Use[T any](ctx context.Context, c *Container, fn func(T) error) (err error) {
	if c == nil || fn == nil {
		return fmt.Errorf("di: Use requires a built container and a callback")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	view, err := c.beginUse()
	if err != nil {
		return err
	}
	defer c.endUse()
	t := reflect.TypeFor[T]()
	plan := view.lookup(t).transient
	if plan == nil {
		return fmt.Errorf("di: no transient provider for %v", t)
	}
	value, err := plan.construct()
	if err != nil {
		return fmt.Errorf("di: %s: %w", plan.name, err)
	}
	instance := value.(T)
	var release func() error
	if c.owner != nil {
		release, err = c.owner.Open(ctx, plan.name, instance)
	}
	defer func() {
		if release != nil {
			err = errors.Join(err, release())
		} else {
			err = errors.Join(err, closeObject(plan.name, instance))
		}
	}()
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return fn(instance)
}

// Inject 和 Use 在锁内登记使用次数，在锁外调用业务代码。
func (c *Container) beginUse() (*snapshot, error) {
	root := c.root()
	root.mu.Lock()
	defer root.mu.Unlock()
	view, err := c.snapshot()
	if err != nil {
		return nil, err
	}
	if c.ready != nil {
		select {
		case <-c.ready:
		default:
			return nil, fmt.Errorf("di: %s is not ready", c.name)
		}
	}
	c.users++
	return view, nil
}

func (c *Container) endUse() {
	root := c.root()
	root.mu.Lock()
	defer root.mu.Unlock()
	c.users--
	if c.users == 0 && c.idle != nil {
		close(c.idle)
	}
}

// Seal 只关闭当前作用域及子服务的准入，不等待在途任务或释放依赖。
func (c *Container) Seal() error {
	if c == nil || c.current.Load() == nil {
		return fmt.Errorf("di: container not built")
	}
	root := c.root()
	root.mu.Lock()
	defer root.mu.Unlock()
	if root.attaching {
		return fmt.Errorf("di: ownership transfer in progress")
	}
	for _, scope := range c.scopes() {
		scope.current.Store(closedSnapshot)
	}
	return nil
}

// Quiesce 拒绝新的使用请求，等待当前作用域及其子服务的注入、回调和清理结束。
// 等待超时时保留共享资源，允许再次等待。
func (c *Container) Quiesce(ctx context.Context) error {
	if err := c.Seal(); err != nil {
		return err
	}
	root := c.root()
	root.mu.Lock()
	var pending []<-chan struct{}
	for _, scope := range c.scopes() {
		if scope.users > 0 {
			if scope.idle == nil {
				scope.idle = make(chan struct{})
			}
			pending = append(pending, scope.idle)
		}
	}
	root.mu.Unlock()
	for _, idle := range pending {
		select {
		case <-idle:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// Close 逆序释放当前容器及子服务的资源。交给应用管理后应由应用统一关闭。
func (c *Container) Close() error {
	if err := c.Quiesce(context.Background()); err != nil {
		return err
	}
	c.once.Do(func() {
		c.closeErr = c.release()
		root := c.root()
		root.mu.Lock()
		c.owner, c.ready = nil, nil
		root.mu.Unlock()
	})
	return c.closeErr
}

// 构建失败时尚未发布实例，直接清理本轮对象，允许修正配置后重新构建。
func (c *Container) release() error {
	var errs []error
	for i := len(c.services) - 1; i >= 0; i-- {
		child := c.services[i]
		if child.current.Load() == nil {
			errs = append(errs, child.release())
		} else {
			errs = append(errs, child.Close())
		}
	}
	for i := len(c.owned) - 1; i >= 0; i-- {
		errs = append(errs, closeObject(c.owned[i].name, c.owned[i].value))
	}
	c.owned = nil
	return errors.Join(errs...)
}

func closeObject(name string, value any) (err error) {
	closer, ok := value.(io.Closer)
	if !ok {
		return nil
	}
	defer func() {
		if cause := recover(); cause != nil {
			err = fmt.Errorf("di: %s Close panic: %v", name, cause)
		}
	}()
	if err := closer.Close(); err != nil {
		return fmt.Errorf("di: %s Close: %w", name, err)
	}
	return nil
}
