package bootstrap

import (
	"testing"

	"github.com/mimis-s/mote/framework/transport/rpc/wire"
	"github.com/mimis-s/mote/server/internal/gateway"
	"github.com/mimis-s/mote/server/internal/gen/actorpb"
)

func TestRejectInvalidChain(t *testing.T) {
	session := &wire.Reference{Kind: gateway.SessionKind, Id: 7}
	player := &wire.Reference{Kind: actorpb.PlayerKind, Id: 7}
	call := &wire.Call{Origin: session, Caller: session, Stack: []*wire.Reference{session}, TargetId: 8, RequestId: 10}
	if authorize(actorpb.PlayerActor_Login_FullMethodName, call) == nil {
		t.Fatal("允许操作其他玩家")
	}
	call.TargetId = 10
	if authorize(actorpb.BattleActor_Fight_FullMethodName, call) == nil {
		t.Fatal("允许网关跳过 Player")
	}
	call.Caller = player
	call.Stack = append(call.Stack, player)
	call.TargetId = 11
	if authorize(actorpb.BattleActor_Fight_FullMethodName, call) == nil {
		t.Fatal("允许替换战斗编号")
	}
	call.TargetId = 10
	call.Stack[0] = player
	if authorize(actorpb.BattleActor_Fight_FullMethodName, call) == nil {
		t.Fatal("允许伪造入口")
	}
}
