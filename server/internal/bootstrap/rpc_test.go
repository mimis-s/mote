package bootstrap

import (
	"testing"

	"github.com/mimis-s/mote/framework/transport/rpc/wire"
	"github.com/mimis-s/mote/server/internal/gateway"
	"github.com/mimis-s/mote/server/internal/gen/actorpb"
)

func TestMatchPermissions(t *testing.T) {
	session := &wire.Reference{Kind: gateway.SessionKind, Id: 7}
	player := &wire.Reference{Kind: actorpb.PlayerKind, Id: 7}
	call := &wire.Call{Origin: session, Caller: player, Stack: []*wire.Reference{session, player}, TargetId: 1, RequestId: 5}
	if authorize(actorpb.MatchActor_Update_FullMethodName, call) != nil {
		t.Fatal("玩家不能进入匹配队列")
	}
	call.TargetId = 2
	if authorize(actorpb.MatchActor_Update_FullMethodName, call) == nil {
		t.Fatal("接受了未授权的匹配实例")
	}
}

func TestRejectInvalidChain(t *testing.T) {
	session := &wire.Reference{Kind: gateway.SessionKind, Id: 7}
	player := &wire.Reference{Kind: actorpb.PlayerKind, Id: 7}
	call := &wire.Call{Origin: session, Caller: session, Stack: []*wire.Reference{session}, TargetId: 8, RequestId: 10}
	if authorize(actorpb.PlayerActor_Login_FullMethodName, call) == nil {
		t.Fatal("允许操作其他玩家")
	}
	call.Origin = &wire.Reference{Kind: gateway.SessionKind, Id: 8}
	for _, method := range []string{actorpb.PlayerActor_Challenge_FullMethodName, actorpb.PlayerActor_Deliver_FullMethodName, actorpb.Session_Forward_FullMethodName} {
		if authorize(method, call) == nil {
			t.Fatal("不允许玩家 7 的邮箱代替玩家 8 发起请求", method)
		}
	}
	if authorize(actorpb.PlayerActor_Login_FullMethodName, call) == nil {
		t.Fatal("登录必须按连接编号寻址")
	}
	call.Origin = session
	if authorize(actorpb.PlayerActor_Challenge_FullMethodName, call) == nil {
		t.Fatal("不能以玩家 7 的身份操作玩家 8")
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
