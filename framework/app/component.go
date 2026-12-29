package app

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/mimis-s/mote/framework/di"
)

// Component 由应用按依赖顺序初始化、启动，按相反顺序释放。
// Init 失败时自行清理。Init 成功后，即使 Start 失败也会调用 Stop。
type Component interface {
	Init(context.Context) error
	Start(context.Context) error
	Stop(context.Context) error
}

// BeforePublisher 在所有组件成功启动后、节点发布前开放节点入口。
// 同步失败返回错误并回滚。入口运行中异常退出时调用 fail，应用撤下目录并停服。
type BeforePublisher interface {
	BeforePublish(ctx context.Context, fail func(error)) error
}

// Drainer 可选。正常关闭时，所有组件排空后才开始释放资源。
type Drainer interface {
	Drain(context.Context) error
}

// Sealer 在撤下目录和等待任何任务前停止新准入。实现须并发安全、幂等且不阻塞。
type Sealer interface {
	Seal()
}

// Quiescer 等待仍持有服务依赖的任务。
// 失败时应用保留整个作用域，后续 Stop 会重试，故实现必须幂等。
type Quiescer interface {
	Quiesce(context.Context) error
}

type step struct {
	name      string        // 组件在容器中的名称，用于定位启停错误。
	component Component     // 执行本步生命周期钩子的组件实例。
	scope     *di.Container // 用于筛选单独停服的组件，一次性组件不设置此字段。
}

// 只接管实现组件接口的实例。普通资源继续由容器关闭。
type componentOwner struct {
	app *Application // 接管组件启停并提供清理时限的应用。
}

func (o componentOwner) Take(scope *di.Container, name string, value any) bool {
	component, ok := value.(Component)
	if ok {
		o.app.steps = append(o.app.steps, step{name, component, scope})
	}
	return ok
}

// Open 让一次性组件复用相同的启停规则，回调结束后由 Use 调用释放函数。
func (o componentOwner) Open(ctx context.Context, name string, value any) (func() error, error) {
	component, ok := value.(Component)
	if !ok {
		return nil, nil
	}
	steps := []step{{name: name, component: component}}
	n, unstarted, err := startSteps(ctx, steps)
	return func() error {
		cleanup, cancel := o.app.cleanupContext(ctx)
		defer cancel()
		if err != nil {
			return errors.Join(closeUnstarted(cleanup, unstarted), stopSteps(cleanup, steps[:n]))
		}
		return errors.Join(drainSteps(cleanup, steps), stopSteps(cleanup, steps))
	}, err
}

func (s step) call(ctx context.Context, phase string, fn func(context.Context) error) (err error) {
	// 单个组件的异常不能阻断其他组件的回滚和释放。
	defer func() {
		if cause := recover(); cause != nil {
			err = fmt.Errorf("app: %s %s panic: %v", s.name, phase, cause)
		}
	}()
	if err := fn(ctx); err != nil {
		return fmt.Errorf("app: %s %s: %w", s.name, phase, err)
	}
	return nil
}

// 返回需要 Stop 的前缀长度和从未调用 Init 的后缀。Init 失败的组件自行清理。
func startSteps(ctx context.Context, steps []step) (int, []step, error) {
	for i, s := range steps {
		if err := ctx.Err(); err != nil {
			return i, steps[i:], err
		}
		if err := s.call(ctx, "Init", s.component.Init); err != nil {
			return i, steps[i+1:], err
		}
		if err := ctx.Err(); err != nil {
			return i + 1, steps[i+1:], err
		}
		if err := s.call(ctx, "Start", s.component.Start); err != nil {
			return i + 1, steps[i+1:], err
		}
	}
	return len(steps), nil, ctx.Err()
}

func sealSteps(ctx context.Context, steps []step) error {
	var err error
	for i := len(steps) - 1; i >= 0; i-- {
		s := steps[i]
		if entry, ok := s.component.(Sealer); ok {
			err = errors.Join(err, s.call(ctx, "Seal", func(context.Context) error {
				entry.Seal()
				return nil
			}))
		}
	}
	return err
}

// Attach 已接管构造结果。未进入 Init 的组件只归还构造阶段取得的资源。
func closeUnstarted(ctx context.Context, steps []step) error {
	var err error
	for i := len(steps) - 1; i >= 0; i-- {
		s := steps[i]
		if c, ok := s.component.(io.Closer); ok {
			err = errors.Join(err, s.call(ctx, "Close", func(context.Context) error { return c.Close() }))
		}
	}
	return err
}

func quiesceSteps(ctx context.Context, steps []step) error {
	for i := len(steps) - 1; i >= 0; i-- {
		s := steps[i]
		if q, ok := s.component.(Quiescer); ok {
			if err := s.call(ctx, "Quiesce", q.Quiesce); err != nil {
				return err
			}
		}
	}
	return nil
}

func drainSteps(ctx context.Context, steps []step) error {
	var errs []error
	for i := len(steps) - 1; i >= 0; i-- {
		s := steps[i]
		if d, ok := s.component.(Drainer); ok {
			errs = append(errs, s.call(ctx, "Drain", d.Drain))
		}
	}
	return errors.Join(errs...)
}

func stopSteps(ctx context.Context, steps []step) error {
	var errs []error
	for i := len(steps) - 1; i >= 0; i-- {
		s := steps[i]
		errs = append(errs, s.call(ctx, "Stop", s.component.Stop))
	}
	return errors.Join(errs...)
}
