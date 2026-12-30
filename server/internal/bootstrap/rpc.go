package bootstrap

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strconv"

	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/config"
	"github.com/mimis-s/mote/framework/transport/rpc"
	"github.com/mimis-s/mote/framework/transport/rpc/wire"
	"github.com/mimis-s/mote/server/internal/gateway"
	"github.com/mimis-s/mote/server/internal/gen/actorpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/local"
	"google.golang.org/grpc/peer"
)

func registerRPC(b *app.Builder) error {
	// 未配置证书时仅允许同机进程联调，内部端口不绑定外网。
	creds := local.NewCredentials()
	opts := actor.GRPCOptions{
		Listen: func(cfg *config.Live[rpc.Config]) (net.Listener, error) {
			return net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(cfg.Get().Port)))
		},
		Role: func(ctx context.Context) actor.Role {
			return callerRole(rpc.CallFrom(ctx).GetCaller().GetKind())
		},
	}
	dir := os.Getenv("MOTE_RPC_TLS_DIR")
	if dir != "" {
		pair, err := tls.LoadX509KeyPair(filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key"))
		if err != nil {
			return err
		}
		pem, err := os.ReadFile(filepath.Join(dir, "ca.crt"))
		if err != nil {
			return err
		}
		ca := x509.NewCertPool()
		if !ca.AppendCertsFromPEM(pem) {
			return errors.New("RPC 根证书无效")
		}
		creds = credentials.NewTLS(&tls.Config{
			MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{pair},
			RootCAs: ca, ClientCAs: ca, ClientAuth: tls.RequireAndVerifyClientCert,
		})
		opts.Listen = rpc.Listen
		opts.Role = peerRole
	}
	opts.Authorize = func(ctx context.Context, method string, call *wire.Call) error {
		if err := authorize(method, call); err != nil {
			return err
		}
		if dir != "" && peerRole(ctx) != callerRole(call.Caller.Kind) {
			return actor.ErrForbidden
		}
		return nil
	}
	opts.Options = []grpc.ServerOption{grpc.Creds(creds)}
	rpc.RegisterClientCache(b, rpc.Policy{}, grpc.WithTransportCredentials(creds.Clone()))
	actor.RegisterGRPC(b, opts)
	return nil
}

func callerRole(kind string) actor.Role {
	switch kind {
	case gateway.SessionKind:
		return actor.Gateway
	case actorpb.PlayerKind:
		return actor.Player
	}
	return 0
}

// 跨主机时只认由集群专用 CA 签发的客户端身份。
func peerRole(ctx context.Context) actor.Role {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return 0
	}
	info, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(info.State.VerifiedChains) == 0 {
		return 0
	}
	switch info.State.VerifiedChains[0][0].Subject.CommonName {
	case "gateway":
		return actor.Gateway
	case "player":
		return actor.Player
	}
	return 0
}

// 网关转交和玩家事件要求完整的同玩家身份，接收网关还会复查登录代次。
func authorize(method string, call *wire.Call) error {
	id := call.GetOrigin().GetId()
	if id <= 0 || call.Origin.Kind != gateway.SessionKind || call.GetCaller().GetId() <= 0 ||
		len(call.Stack) == 0 || call.Stack[0].GetKind() != gateway.SessionKind || call.Stack[0].GetId() <= 0 {
		return actor.ErrForbidden
	}
	switch method {
	case actorpb.Session_Forward_FullMethodName, actorpb.PlayerActor_Deliver_FullMethodName, actorpb.PlayerActor_NextNotice_FullMethodName,
		actorpb.PlayerActor_Login_FullMethodName, actorpb.PlayerActor_Challenge_FullMethodName,
		actorpb.PlayerActor_Match_FullMethodName, actorpb.PlayerActor_GetMatch_FullMethodName:
		if len(call.Stack) == 1 && call.Caller.Kind == gateway.SessionKind && call.Caller.Id == id && call.Stack[0].Id == id && call.TargetId == id {
			return nil
		}
	case actorpb.BattleActor_Fight_FullMethodName, actorpb.MatchActor_Update_FullMethodName:
		target := call.RequestId
		if method == actorpb.MatchActor_Update_FullMethodName {
			target = 1
		}
		if len(call.Stack) == 2 && call.Stack[0].Id == id && call.Caller.Kind == actorpb.PlayerKind && call.Caller.Id == id && call.Stack[1].GetKind() == actorpb.PlayerKind &&
			call.Stack[1].GetId() == id && call.TargetId == target && call.RequestId > 0 {
			return nil
		}
	}
	return actor.ErrForbidden
}
