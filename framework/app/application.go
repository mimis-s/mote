// app 包协调节点构建、启动、运行和停服。
package app

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"slices"
	"sync"
	"syscall"
	"time"

	"github.com/mimis-s/mote/framework/di"
)

type phase uint8

const (
	initial phase = iota
	built         // Builder 已完成构造，应用持有节点，尚未接管组件。
	starting
	running
	closing
	stopped
)

// Application 管理一个节点。超时配置应在启动前设定。
type Application struct {
	// StartTimeout 指定所有组件共享的启动时限，默认 30 秒。
	StartTimeout time.Duration
	// StopTimeout 指定启动回滚和自动停服的清理时限，默认 30 秒。
	StopTimeout time.Duration

	node      *di.Container // 节点根容器，持有共享依赖和各服务作用域。
	ready     chan struct{} // 所有组件启动成功后关闭，通知等待方节点已就绪。
	done      chan struct{} // 节点停服或启动失败清理结束后关闭。
	steps     []step        // 按启动顺序保存仍由应用管理的组件。
	rollback  bool          // 启动失败后重试清理时仍跳过业务 Drain。
	services  []string      // 当前节点实际启用、尚未撤下的服务名称。
	directory Directory     // 可选的节点级目录，只在所有组件启动成功后发布。
	loss      error         // 节点身份失效或入口异常退出触发的停服原因。
	autoStop  chan error    // 向 Run 返回自动停服结果，排空超时时 done 仍需保持打开。

	mu              sync.Mutex              // 保护启停状态，调用组件方法前释放。
	busy            chan struct{}           // 当前启停操作完成时关闭，空闲时为 nil。
	phase           phase                   // 节点当前所处的生命周期阶段。
	ran             bool                    // 标记是否已调用过 Run，防止重复运行。
	cancelStart     context.CancelFunc      // 整个节点停服时用于取消正在进行的启动。
	stoppedServices map[*di.Container]error // 各服务单独停服的结果，重复停止时直接返回。
	stopErr         error                   // 节点停服或启动回滚期间的清理错误。
}

// New 接收已完成依赖登记的根容器，启动和停服各自默认限时 30 秒。
func New(node *di.Container) *Application {
	return &Application{
		node:            node,
		done:            make(chan struct{}),
		stoppedServices: make(map[*di.Container]error),
		ready:           make(chan struct{}),
		StartTimeout:    30 * time.Second,
		StopTimeout:     30 * time.Second,
	}
}

// Readiness 供节点管理入口查询当前是否接收流量，业务组件无需持有整个 Application。
type Readiness interface {
	IsReady() bool
}

// ReadySignal 由 Builder 注入。入口等待就绪时也必须监听自身的关闭信号。
type ReadySignal <-chan struct{}

// IsReady 仅在节点成功发布且尚未进入停服流程时返回 true。
// 单独停止服务不会改变节点状态。失去租约后即使仍在等待清理，也必须立即摘流。
func (a *Application) IsReady() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.phase == running && a.loss == nil
}

// Ready 在所有组件启动成功后关闭。启动失败时调用方应读取 Run 的错误。
func (a *Application) Ready() <-chan struct{} { return a.ready }

// RunWithSignals 供进程入口使用，收到 Ctrl+C 或 SIGTERM 后沿用 Run 的停服流程。
// 嵌入式应用或自行管理系统信号的程序可直接调用 Run。
func (a *Application) RunWithSignals(ctx context.Context) error {
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	return a.Run(ctx)
}

// Run 只可执行一次。运行上下文取消后开始停服，清理使用独立的超时预算。
func (a *Application) Run(ctx context.Context) error {
	a.mu.Lock()
	if a.ran {
		a.mu.Unlock()
		return fmt.Errorf("app: already run")
	}
	a.ran = true
	a.mu.Unlock()
	if err := a.Start(ctx); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
	case <-a.done:
	case err := <-a.autoStop:
		return err
	}
	cleanup, cancel := a.cleanupContext(ctx)
	defer cancel()
	return a.Stop(cleanup)
}

// Start 按需构建节点，按依赖顺序启动组件。全部成功后才允许一次性回调。
func (a *Application) Start(ctx context.Context) error {
	if a.node == nil || a.StartTimeout <= 0 || a.StopTimeout <= 0 {
		return fmt.Errorf("app: a node and positive timeouts are required")
	}
	a.mu.Lock()
	if a.phase == running {
		a.mu.Unlock()
		return nil
	}
	if a.phase != initial && a.phase != built {
		a.mu.Unlock()
		return fmt.Errorf("app: already starting or stopped")
	}
	ctx, cancel := context.WithTimeout(ctx, a.StartTimeout)
	defer cancel()
	needsBuild := a.phase == initial
	a.phase, a.busy, a.cancelStart = starting, make(chan struct{}), cancel
	a.mu.Unlock()

	var err error
	if needsBuild {
		err = a.node.Build()
	}
	if err == nil {
		err = a.node.Attach(componentOwner{a}, a.ready)
	}
	if err != nil {
		// 构建失败由容器清理。接管失败时不能关闭其他应用正在使用的节点。
		a.mu.Lock()
		a.cancelStart = nil
		a.finishStop(nil)
		a.mu.Unlock()
		return fmt.Errorf("app: build: %w", err)
	}
	// 先检查节点目录是否唯一，避免配置错误时向多个后端申请身份。
	a.directory, err = a.nodeDirectory()
	var n int
	unstarted := a.steps
	if err == nil {
		n, unstarted, err = startSteps(ctx, a.steps)
	}
	var failed <-chan error
	if err == nil {
		failed, err = a.openEntrances(ctx)
	}
	publishing := err == nil && a.directory != nil
	var lost <-chan error
	if publishing {
		err = a.publish(ctx, a.services)
		if err == nil {
			lost = a.directory.Lost()
		}
	}
	a.mu.Lock()
	a.cancelStart = nil
	if err == nil {
		err = ctx.Err()
	}
	if err == nil {
		select {
		case err = <-failed:
		case err = <-lost:
		default:
		}
	}
	if err == nil {
		a.phase = running
		if lost != nil || failed != nil {
			a.autoStop = make(chan error, 1)
			go a.watchNode(failed, lost)
		}
		close(a.ready)
		a.finish()
		a.mu.Unlock()
		return nil
	}
	// 复用停服流程和等待预算。超时后只保留可重试的已初始化前缀。
	a.steps = a.steps[:n:n]
	a.phase, a.rollback = closing, true
	if !publishing {
		a.directory = nil
	}
	a.mu.Unlock()
	cleanup, release := a.cleanupContext(ctx)
	defer release()
	return errors.Join(err, a.shutdown(cleanup, "", a.node, a.steps, unstarted))
}

func (a *Application) nodeDirectory() (Directory, error) {
	var directory Directory
	for _, s := range a.steps {
		if d, ok := s.component.(Directory); ok && s.scope == a.node {
			if directory != nil {
				return nil, errors.New("app: multiple node directories")
			}
			directory = d
		}
	}
	return directory, nil
}

func (a *Application) publish(ctx context.Context, names []string) error {
	return (step{name: "directory"}).call(ctx, "PublishServices", func(ctx context.Context) error {
		return a.directory.PublishServices(ctx, slices.Clone(names))
	})
}

func (a *Application) openEntrances(ctx context.Context) (<-chan error, error) {
	var failures chan error
	for _, s := range a.steps {
		p, ok := s.component.(BeforePublisher)
		if !ok || s.scope != a.node {
			continue
		}
		if failures == nil {
			failures = make(chan error, 1)
		}
		fail := func(err error) {
			if err != nil {
				select {
				case failures <- fmt.Errorf("app: %s: %w", s.name, err):
				default:
				}
			}
		}
		if err := s.call(ctx, "BeforePublish", func(ctx context.Context) error { return p.BeforePublish(ctx, fail) }); err != nil {
			return nil, err
		}
		select {
		case err := <-failures:
			return nil, err
		default:
		}
	}
	return failures, ctx.Err()
}

func (a *Application) watchNode(failed, lost <-chan error) {
	var cause error
	select {
	case <-a.done:
		return
	case cause = <-lost:
	case cause = <-failed:
	}
	if cause == nil {
		return
	}
	a.mu.Lock()
	a.loss = cause
	// 单服务正在排空时，整节点失权不能等它结束才停止其他入口。
	var active []step
	if a.phase == running && a.busy != nil {
		active = slices.Clone(a.steps)
	}
	a.mu.Unlock()
	ctx, cancel := a.cleanupContext(context.Background())
	defer cancel()
	var err error
	if active != nil {
		err = errors.Join(sealSteps(ctx, active), a.node.Seal())
	}
	err = errors.Join(err, a.Stop(ctx))
	if !errors.Is(err, cause) {
		err = errors.Join(cause, err)
	}
	a.autoStop <- err
}

// Stop 取消进行中的启动，或排空并停止所有仍在运行的服务及节点组件。
// 由 Builder 构建但未启动的应用只释放节点资源，不执行组件钩子。
func (a *Application) Stop(ctx context.Context) error {
	return a.stop(ctx, "")
}

// StopService 只关闭指定服务，保留节点共享对象和其他服务。
func (a *Application) StopService(ctx context.Context, name string) error {
	if name == "" {
		return fmt.Errorf("app: service name is required")
	}
	return a.stop(ctx, name)
}

func (a *Application) stop(ctx context.Context, name string) error {
	target, steps, err := a.beginStop(ctx, name)
	if target == nil {
		return err
	}
	return a.shutdown(ctx, name, target, steps, nil)
}

func (a *Application) shutdown(ctx context.Context, name string, target *di.Container, steps, unstarted []step) error {
	// 先封闭全部入口。目录网络调用、DI 使用者和各组件都可能耗尽剩余预算。
	err := errors.Join(sealSteps(ctx, steps), target.Seal())
	unused := closeUnstarted(ctx, unstarted)
	var withdraw error
	if a.directory != nil {
		if name == "" {
			a.services = nil
		} else {
			a.services = slices.DeleteFunc(a.services, func(n string) bool { return n == name })
		}
		withdraw = a.publish(ctx, a.services)
	}
	// 等待超时保留组件和依赖，允许再次 Stop。排空开始后则尽量完成所有清理。
	if err == nil {
		err = target.Quiesce(ctx)
	}
	if err == nil {
		err = quiesceSteps(ctx, steps)
	}
	if err != nil {
		a.mu.Lock()
		a.finish()
		a.mu.Unlock()
		return errors.Join(unused, withdraw, err)
	}
	if !a.rollback {
		err = drainSteps(ctx, steps)
	}
	err = errors.Join(unused, withdraw, err, stopSteps(ctx, steps), target.Close(), ctx.Err())

	a.mu.Lock()
	defer a.mu.Unlock()
	if target == a.node {
		err = errors.Join(err, a.loss)
		a.finishStop(err)
	} else {
		a.steps = slices.DeleteFunc(a.steps, func(s step) bool { return s.scope == target })
		a.stoppedServices[target] = err
		a.finish()
	}
	return err
}

// 等前一次启停结束，选出本次要停止的组件。若已关闭，返回上次结果。
func (a *Application) beginStop(ctx context.Context, name string) (*di.Container, []step, error) {
	a.mu.Lock()
	for a.busy != nil {
		if name == "" && a.cancelStart != nil {
			a.cancelStart()
		}
		done := a.busy
		a.mu.Unlock()
		select {
		case <-done:
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		}
		a.mu.Lock()
	}
	defer a.mu.Unlock()
	switch a.phase {
	case initial:
		return nil, nil, fmt.Errorf("app: not started")
	case built:
		if name != "" {
			return nil, nil, fmt.Errorf("app: not started")
		}
	case stopped:
		return nil, nil, a.stopErr
	}
	if name == "" {
		a.phase, a.busy = closing, make(chan struct{})
		return a.node, a.steps, nil
	}
	if a.phase == closing || a.loss != nil {
		return nil, nil, fmt.Errorf("app: node is closing")
	}

	target := a.node.Service(name)
	if target == nil {
		return nil, nil, fmt.Errorf("app: unknown service %q", name)
	}
	if err, ok := a.stoppedServices[target]; ok {
		return nil, nil, err
	}
	var steps []step
	for _, s := range a.steps {
		if s.scope == target {
			steps = append(steps, s)
		}
	}
	a.busy = make(chan struct{})
	return target, steps, nil
}

func (a *Application) finish() {
	close(a.busy)
	a.busy = nil
}

func (a *Application) finishStop(err error) {
	a.phase, a.stopErr = stopped, err
	a.steps = nil
	close(a.done)
	a.finish()
}

// 回滚不能沿用已取消的启动上下文，所有清理步骤共享一次超时预算。
func (a *Application) cleanupContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), a.StopTimeout)
}
