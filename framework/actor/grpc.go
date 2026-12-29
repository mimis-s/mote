package actor

import (
	"context"
	"errors"
	"fmt"
	"net"
	"reflect"
	"slices"

	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/config"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/framework/registry"
	"github.com/mimis-s/mote/framework/transport/rpc"
	"google.golang.org/grpc"
)

// GRPCFactory 供生成代码使用。服务全名和适配器都来自同一份 gRPC 描述。
func GRPCFactory[T, D, S any](create func(context.Context, int64, *D) (*T, error), desc *grpc.ServiceDesc,
	adapter func(*Runtime, func(context.Context) Role) S,
	subscriptions ...Subscription[T],
) Member {
	// gRPC 遇到类型不匹配会直接退出进程，在装配阶段先校验。
	if desc == nil || adapter == nil || reflect.TypeFor[S]().Kind() != reflect.Interface || reflect.TypeOf(desc.HandlerType) != reflect.TypeFor[*S]() {
		return Member{}
	}
	service := *desc
	m := Factory(service.ServiceName, create, subscriptions...)
	m.grpc = func(server *grpc.Server, r *Runtime, role func(context.Context) Role) {
		server.RegisterService(&service, adapter(r, role))
	}
	return m
}

type grpcBinding func(*grpc.Server, *Runtime, func(context.Context) Role)

// GRPCOptions 只配置节点级入口。需要对外提供的服务由本机启用的生成工厂决定。
type GRPCOptions struct {
	Authorize rpc.Authorize                                        // 校验受信对端、方法权限和调用元数据。
	Role      func(context.Context) Role                           // 根据已认证的对端解析角色。
	Options   []grpc.ServerOption                                  // 传输凭证等额外服务端选项。
	Listen    func(*config.Live[rpc.Config]) (net.Listener, error) // 可选监听工厂，默认使用 rpc.Listen。
}

// RegisterGRPC 在节点登记一次。单点或没有本地生成工厂时不创建服务端、不占用端口。
func RegisterGRPC(b *app.Builder, opts GRPCOptions) {
	opts.Options = slices.Clone(opts.Options)
	if opts.Listen == nil {
		opts.Listen = rpc.Listen
	}
	b.Add(di.SingleProvide(grpcFactory{opts}))
}

type grpcFactory struct {
	opts GRPCOptions // 各次构建复用的只读配置。
}

func (f grpcFactory) Constructor(mode app.Mode, r *Runtime, reg di.Optional[*registry.Registry], live di.Optional[*config.Live[rpc.Config]]) (*grpcHost, error) {
	h := &grpcHost{}
	if mode == app.Cluster {
		h.runtime, h.registry, h.config, h.opts = r, reg.Value, live.Value, f.opts
	}
	return h, nil
}

type grpcHost struct {
	runtime  *Runtime                 // 单点模式为空。
	registry *registry.Registry       // 启动时提供本进程的身份与代次。
	config   *config.Live[rpc.Config] // 与客户端复用节点 RPC 配置。
	opts     GRPCOptions              // 启动层提供的鉴权与监听参数。
	server   *grpc.Server             // 每个节点最多创建一个 Actor 服务端。
	done     chan struct{}            // 等待 Serve 退出并关闭监听器。
}

func (h *grpcHost) Init(context.Context) error { return nil }

// Start 在节点组件阶段读取已构建的本地工厂，此时服务尚未激活，不开放网络入口。
func (h *grpcHost) Start(context.Context) error {
	if h.runtime == nil || len(h.runtime.bindings) == 0 {
		return nil
	}
	if h.registry == nil || h.opts.Authorize == nil || h.opts.Role == nil {
		return errors.New("actor: gRPC requires registry, authorization and peer role")
	}
	self, err := h.registry.Self()
	if err != nil {
		return err
	}
	target := rpc.Target{InstanceID: self.InstanceID, Generation: self.Generation, Endpoint: self.Endpoint}
	options := rpc.ServerOptions(target, h.opts.Authorize)
	if h.runtime.tracer != nil {
		options = append(options, rpc.TraceServerOptions(h.runtime.tracer)...)
	}
	h.server = grpc.NewServer(append(options, h.opts.Options...)...)
	// 本地装配时已拒绝重复 Kind，每种类型只注册一次，与实例和池大小无关。
	for _, bind := range h.runtime.bindings {
		bind(h.server, h.runtime, h.opts.Role)
	}
	return nil
}

// BeforePublish 在所有服务完成预热后绑定端口。绑定失败时应用不会发布节点。
func (h *grpcHost) BeforePublish(ctx context.Context, fail func(error)) error {
	if h.server == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	ln, err := h.opts.Listen(h.config)
	if err != nil {
		return fmt.Errorf("actor: gRPC listen: %w", err)
	}
	if ln == nil {
		return errors.New("actor: missing gRPC listener")
	}
	h.done = make(chan struct{})
	go func() {
		err := h.server.Serve(ln)
		if errors.Is(err, grpc.ErrServerStopped) {
			err = nil
		}
		if err != nil {
			fail(fmt.Errorf("actor: gRPC serve: %w", err))
		}
		close(h.done)
	}()
	return nil
}

// Stop 兼容端口尚未开放时的启动回滚。服务组已先行封闭，等待剩余响应发送完成。
func (h *grpcHost) Stop(ctx context.Context) error {
	if h.server == nil {
		return nil
	}
	if h.done == nil {
		h.server.Stop()
		return nil
	}
	stopped := make(chan struct{})
	go func() { h.server.GracefulStop(); close(stopped) }()
	select {
	case <-stopped:
	case <-ctx.Done():
		h.server.Stop()
		<-stopped
	}
	<-h.done
	return ctx.Err()
}
