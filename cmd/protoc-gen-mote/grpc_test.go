package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	pb "github.com/mimis-s/mote/cmd/protoc-gen-mote/testdata/bagpb"
	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/config"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/framework/registry"
	"github.com/mimis-s/mote/framework/transport/rpc"
	"github.com/mimis-s/mote/framework/transport/rpc/wire"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func cluster(t *testing.T, endpoint string, svc *gameService) *app.Builder {
	t.Helper()
	b := app.NewBuilder().WithMode(app.Cluster).WithServices("player").AddService(svc).Add(di.Single[*actor.Runtime]())
	registry.Register(b, registry.Config{Endpoint: endpoint, Redis: registry.RedisConfig{Addrs: []string{miniredis.RunT(t).Addr()}}})
	return b
}

// 只测试回环连接。部署时应由服务端认证信息判定来源。
func serverOptions() actor.GRPCOptions {
	return actor.GRPCOptions{
		Authorize: func(_ context.Context, method string, call *wire.Call) error {
			if method != pb.BagActor_ConsumeItem_FullMethodName || call.TargetId != 7 {
				return actor.ErrForbidden
			}
			return nil
		},
		Role: func(context.Context) actor.Role { return actor.Gateway },
	}
}

func TestAutoRegisterGRPC(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	svc := &gameService{name: "player"}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	defer ln.Close()
	b := cluster(t, ln.Addr().String(), svc)
	opts := serverOptions()
	var listens int
	opts.Listen = func(*config.Live[rpc.Config]) (net.Listener, error) {
		listens++
		reg, err := di.Resolve[*registry.Registry](svc.scope)
		if err != nil {
			return nil, err
		}
		self, err := reg.Self()
		if err != nil {
			return nil, err
		}
		if len(self.Services) != 0 {
			return nil, errors.New("监听前已经发布服务")
		}
		return ln, nil
	}
	actor.RegisterGRPC(b, opts)
	a, err := b.Build()
	must(t, err)
	defer a.Stop(context.Background())
	if listens != 0 {
		t.Fatal("构建时不应监听")
	}
	must(t, a.Start(ctx))
	if listens != 1 {
		t.Fatal(listens)
	}
	reg, err := di.Resolve[*registry.Registry](svc.scope)
	must(t, err)
	self, err := reg.Self()
	must(t, err)
	if len(self.Services) != 1 || self.Services[0] != "player" {
		t.Fatal(self)
	}
	target := rpc.Target{InstanceID: self.InstanceID, Generation: self.Generation, Endpoint: self.Endpoint}
	client, err := rpc.Dial(ctx, target, rpc.Policy{}, grpc.WithTransportCredentials(insecure.NewCredentials()))
	must(t, err)
	defer client.Close()
	// 没有手动创建或注册任何适配器，通过标准客户端访问自动装配的入口。
	stub := pb.NewBagActorClient(client.Conn())
	caller := &wire.Reference{Kind: session.Kind, Id: session.ID}
	call := func(id int64) (*pb.ConsumeResponse, error) {
		in := rpc.WithCall(ctx, &wire.Call{TargetId: id, Caller: caller, Origin: caller, RequestId: 123, CallId: 45, Stack: []*wire.Reference{caller}})
		return stub.ConsumeItem(in, &pb.ConsumeRequest{Count: 2})
	}
	if _, err := call(8); status.Code(err) != codes.PermissionDenied || rpc.StageOf(err) != rpc.NotExecuted {
		t.Fatal("绕过授权", err)
	}
	for _, want := range []int64{8, 6} {
		out, err := call(7)
		must(t, err)
		if out.Remaining != want {
			t.Fatal(out)
		}
	}
	must(t, a.StopService(ctx, "player"))
	if _, err := call(7); status.Code(err) != codes.Unavailable || rpc.StageOf(err) != rpc.NotExecuted {
		t.Fatal("已撤下的服务仍在接收请求", err)
	}
	must(t, a.Stop(ctx))
	if conn, err := net.DialTimeout("tcp", self.Endpoint, time.Second); err == nil {
		conn.Close()
		t.Fatal("停服没有关闭监听")
	}
}

func TestSkipGRPCListener(t *testing.T) {
	player := &gameService{name: "player"}
	b := app.NewBuilder().Add(di.Single[*actor.Runtime]()).AddService(&gameService{name: "gateway"}, player)
	actor.RegisterGRPC(b, actor.GRPCOptions{Listen: func(*config.Live[rpc.Config]) (net.Listener, error) {
		return nil, errors.New("不应打开端口")
	}})
	for _, mode := range []app.Mode{app.Cluster, app.Standalone} {
		if mode == app.Cluster {
			b.WithServices("gateway")
		} else {
			b.WithServices("player")
		}
		a, err := b.WithMode(mode).Build()
		must(t, err)
		must(t, a.Start(context.Background()))
		must(t, a.Stop(context.Background()))
	}
}

func TestGRPCStartRollback(t *testing.T) {
	for _, reason := range []string{"authorization", "role", "port"} {
		t.Run(reason, func(t *testing.T) {
			ln, err := net.Listen("tcp", ":0")
			must(t, err)
			defer ln.Close()
			port := ln.Addr().(*net.TCPAddr).Port
			path := filepath.Join(t.TempDir(), "config.yaml")
			must(t, os.WriteFile(path, []byte(fmt.Sprintf("rpc:\n  port: %d\n", port)), 0600))
			cfg, err := config.Load(path)
			must(t, err)
			svc := &gameService{name: "player"}
			b := cluster(t, fmt.Sprintf("localhost:%d", port), svc).Add(di.Supply(cfg))
			rpc.RegisterFromConfig(b)
			opts := serverOptions()
			want := "gRPC requires"
			switch reason {
			case "authorization":
				opts.Authorize = nil
			case "role":
				opts.Role = nil
			case "port":
				want = "gRPC listen"
			}
			actor.RegisterGRPC(b, opts)
			a, err := b.Build()
			must(t, err)
			reg, err := di.Resolve[*registry.Registry](svc.scope)
			must(t, err)
			if err = a.Start(context.Background()); err == nil || !strings.Contains(err.Error(), want) {
				t.Fatal(err)
			}
			select {
			case <-a.Ready():
				t.Fatal("启动失败仍就绪")
			default:
			}
			if _, err := reg.Self(); !errors.Is(err, registry.ErrClosed) {
				t.Fatal("回滚没有释放节点身份", err)
			}
		})
	}
}

func TestGRPCListenerFailureStopsNode(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	svc := &gameService{name: "player"}
	b := cluster(t, "localhost:9100", svc)
	opts := serverOptions()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	defer ln.Close()
	var listening atomic.Bool
	opts.Listen = func(*config.Live[rpc.Config]) (net.Listener, error) { listening.Store(true); return ln, nil }
	actor.RegisterGRPC(b, opts)
	a, err := b.Build()
	must(t, err)
	reg, err := di.Resolve[*registry.Registry](svc.scope)
	must(t, err)
	result := make(chan error, 1)
	go func() { result <- a.Run(ctx) }()
	select {
	case <-a.Ready():
	case err := <-result:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if !listening.Load() {
		t.Fatal("未监听就绪")
	}
	must(t, ln.Close())
	select {
	case err := <-result:
		if !errors.Is(err, net.ErrClosed) {
			t.Fatal("未上报监听故障", err)
		}
	case <-ctx.Done():
		t.Fatal("监听失效后没有停服")
	}
	if _, err := reg.Self(); !errors.Is(err, registry.ErrClosed) {
		t.Fatal(err)
	}
}
