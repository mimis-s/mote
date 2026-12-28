package rpc

import (
	"context"
	"errors"
	"io"

	"github.com/mimis-s/mote/framework/transport/rpc/wire"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Deliver 按绑定校验连接代次和增量基准。过期绑定可直接忽略，缺少基准时返回 ErrGap。
// 返回 nil 只代表网关已经处理，不代表浏览器收到了消息。
type Deliver func(context.Context, *wire.Update) error

type gateway struct {
	wire.UnimplementedGatewayPushServer         // 保持生成接口向前兼容。
	deliver                             Deliver // 网关负责校验绑定和分发。
}

// RegisterPush 在启动时注册一次网关推送适配器。
func RegisterPush(server grpc.ServiceRegistrar, deliver Deliver) error {
	if deliver == nil {
		return errors.New("rpc: missing gateway delivery handler")
	}
	wire.RegisterGatewayPushServer(server, &gateway{deliver: deliver})
	return nil
}

func (g *gateway) Push(stream wire.GatewayPush_PushServer) error {
	for seq := uint64(1); ; seq++ {
		b, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if b.Sequence != seq || len(b.Updates) == 0 || len(b.Updates) > batchLimit {
			return status.Error(codes.InvalidArgument, "invalid push batch")
		}
		ack := &wire.PushAck{Sequence: seq}
		for _, u := range b.Updates {
			if u.GetBinding() == nil || u.Part >= max(1, u.Parts) || len(u.Payload) > chunkSize {
				return status.Error(codes.InvalidArgument, "invalid push update")
			}
			if err = g.deliver(stream.Context(), u); errors.Is(err, ErrGap) {
				ack.Resync = append(ack.Resync, u.Binding)
			} else if err != nil {
				return status.Error(codes.Internal, "gateway delivery failed")
			}
		}
		if err = stream.Send(ack); err != nil {
			return err
		}
	}
}
