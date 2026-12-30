package main

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/gorilla/websocket"
	"github.com/mimis-s/mote/server/internal/bootstrap"
	"github.com/mimis-s/mote/server/internal/gen/gamepb"
	kcp "github.com/xtaci/kcp-go/v5"
	"google.golang.org/protobuf/proto"
)

func lobby(t *testing.T, c *websocket.Conn, seq uint32, command *gamepb.ReqMatch) *gamepb.RespMatch {
	t.Helper()
	out := send(t, c, &gamepb.ReqEnvelope{Version: 1, Seq: seq, Body: &gamepb.ReqEnvelope_Match{Match: command}})
	if out.GetMatch() == nil {
		t.Fatal(out)
	}
	return out.GetMatch()
}

func ready(t *testing.T, c *websocket.Conn, mid string) {
	t.Helper()
	out := receive(t, c, 0)
	if out.GetMatchReady().GetMatchId() != mid {
		t.Fatal("未收到本局的匹配成功通知", out)
	}
}

func info(t *testing.T, c *websocket.Conn, seq uint32) *gamepb.RespGetMatch {
	t.Helper()
	out := send(t, c, &gamepb.ReqEnvelope{Version: 1, Seq: seq, Body: &gamepb.ReqEnvelope_GetMatch_{GetMatch_: &gamepb.ReqGetMatch{}}})
	if out.GetMatchInfo() == nil {
		t.Fatal(out)
	}
	return out.GetMatchInfo()
}

func connectBattle(t *testing.T, access *gamepb.RespGetMatch) net.Conn {
	t.Helper()
	if len(access.GetTicket()) != 32 {
		t.Fatal("缺少战斗凭证")
	}
	c, err := kcp.DialWithOptions(access.KcpEndpoint, nil, 0, 0)
	must(t, err)
	c.SetNoDelay(1, 10, 2, 1)
	t.Cleanup(func() { _ = c.Close() })
	move(t, c, &gamepb.ReqBattleInput{Ticket: access.Ticket})
	return c
}

func move(t *testing.T, c net.Conn, in *gamepb.ReqBattleInput) {
	t.Helper()
	raw, err := proto.Marshal(in)
	must(t, err)
	must(t, c.SetWriteDeadline(time.Now().Add(2*time.Second)))
	_, err = c.Write(append(binary.BigEndian.AppendUint32(nil, uint32(len(raw))), raw...))
	must(t, err)
}

func frame(t *testing.T, c net.Conn) *gamepb.RespBattleSnapshot {
	t.Helper()
	must(t, c.SetReadDeadline(time.Now().Add(3*time.Second)))
	var header [4]byte
	_, err := io.ReadFull(c, header[:])
	must(t, err)
	size := binary.BigEndian.Uint32(header[:])
	if size == 0 || size > 65536 {
		t.Fatal(size)
	}
	raw := make([]byte, size)
	_, err = io.ReadFull(c, raw)
	must(t, err)
	out := new(gamepb.RespBattleSnapshot)
	must(t, proto.Unmarshal(raw, out))
	return out
}

func openLobby(t *testing.T, addr, name string) (*websocket.Conn, string) {
	t.Helper()
	c, _, err := websocket.DefaultDialer.Dial("ws://"+addr+"/ws/v1", nil)
	must(t, err)
	t.Cleanup(func() { _ = c.Close() })
	id := account(t, c, 1, name).GetProfile().GetPlayerId()
	if id == "" {
		t.Fatal("登录失败")
	}
	return c, id
}

// 单点用 60 条独立的 WebSocket 和 KCP 连接开满真人房。
func TestFullMatch(t *testing.T) {
	t.Setenv("MOTE_SERVICES", "")
	t.Setenv("MOTE_NATS_URL", "")
	t.Setenv("MOTE_RPC_TLS_DIR", "")
	addr := address(t)
	node, err := bootstrap.Build([]string{"--mode", "standalone", "--config", configFile(t, addr, miniredis.RunT(t).Addr())})
	must(t, err)
	must(t, node.Start(context.Background()))
	defer node.Stop(context.Background())
	var clients []*websocket.Conn
	for i := range 60 {
		c, _ := openLobby(t, addr, fmt.Sprintf("pilot_%02d", i))
		clients = append(clients, c)
	}
	var mid string
	for i, c := range clients {
		reply := lobby(t, c, 2, &gamepb.ReqMatch{Action: gamepb.MatchAction_JOIN, Mode: gamepb.MatchMode_FIREARMS})
		if i == 0 {
			mid = reply.MatchId
		}
		if reply.MatchId != mid || reply.Humans != uint32(i+1) || reply.Phase != gamepb.MatchPhase_QUEUED {
			t.Fatal(reply)
		}
	}
	var conns []net.Conn
	for _, c := range clients {
		ready(t, c, mid)
		access := info(t, c, 3)
		if access.Status.MatchId != mid {
			t.Fatal(access)
		}
		conns = append(conns, connectBattle(t, access))
	}
	for _, c := range conns {
		s := frame(t, c)
		if s.Status.MatchId != mid || s.Status.Phase != gamepb.MatchPhase_PLAYING || s.Status.Bots != 0 || len(s.Fighters) != 60 {
			t.Fatal(s.Status)
		}
	}
	t.Log("60 个独立登录账号已通过 KCP 收到同局全量快照")
}

// 两个网关经 mTLS 入队，收到通知即停掉匹配进程。入场和重登仅依赖 Redis 与原战斗服。
func TestClusterMatch(t *testing.T) {
	t.Setenv("MOTE_SERVICES", "")
	t.Setenv("MOTE_NATS_URL", "")
	redis := miniredis.RunT(t).Addr()
	dirs := credentialsFor(t)
	t.Setenv("MOTE_RPC_TLS_DIR", dirs["match"])
	_, stopMatch := launchService(t, "match", redis, "")
	for _, service := range []string{"battle", "player"} {
		t.Setenv("MOTE_RPC_TLS_DIR", dirs[service])
		startService(t, service, redis, "")
	}
	first, second := address(t), address(t)
	t.Setenv("MOTE_RPC_TLS_DIR", dirs["gateway"])
	startService(t, "gateway", redis, second)
	node, err := bootstrap.Build([]string{"--mode", "cluster", "--services", "gateway", "--config", configFile(t, first, redis)})
	must(t, err)
	must(t, node.Start(context.Background()))
	defer node.Stop(context.Background())
	a, id := openLobby(t, first, "first")
	b, _ := openLobby(t, second, "second")
	join := &gamepb.ReqMatch{Action: gamepb.MatchAction_JOIN, Mode: gamepb.MatchMode_BLADES}
	initial := lobby(t, a, 2, join)
	cancel := lobby(t, a, 3, &gamepb.ReqMatch{Action: gamepb.MatchAction_CANCEL, MatchId: initial.MatchId})
	if cancel.Phase != gamepb.MatchPhase_IDLE {
		t.Fatal("取消失败")
	}
	qa, qb := lobby(t, a, 4, join), lobby(t, b, 2, join)
	if qa.MatchId == initial.MatchId || qa.MatchId != qb.MatchId || qb.Humans != 2 {
		t.Fatal(qa, qb)
	}
	// 不发任何轮询或 KCP 数据包，匹配服仍须独立推进并通知两个网关。
	ready(t, a, qa.MatchId)
	ready(t, b, qb.MatchId)
	stopMatch()
	left, right := info(t, a, 5), info(t, b, 3)
	if left.Status.MatchId != qa.MatchId || right.Status.MatchId != qa.MatchId || left.KcpEndpoint == "" || left.KcpEndpoint != right.KcpEndpoint || left.StartedAtMs != right.StartedAtMs || left.MapSeed != right.MapSeed {
		t.Fatal("两人查询到不同的开局数据")
	}
	c, d := connectBattle(t, left), connectBattle(t, right)
	before, other := frame(t, c), frame(t, d)
	if len(other.Fighters) != 60 || before.Status.Bots != 58 || before.MapSeed != other.MapSeed || before.MapSeed != left.MapSeed {
		t.Fatal("开局不一致")
	}
	replay := connectBattle(t, left)
	must(t, replay.SetReadDeadline(time.Now().Add(400*time.Millisecond)))
	if n, _ := replay.Read(make([]byte, 4)); n != 0 {
		t.Fatal("重复凭证被接受")
	}
	_ = replay.Close()
	fighter := func(s *gamepb.RespBattleSnapshot) *gamepb.Fighter {
		for _, f := range s.Fighters {
			if f.PlayerId == id {
				return f
			}
		}
		t.Fatal("缺少玩家")
		return nil
	}
	move(t, c, &gamepb.ReqBattleInput{Seq: 2, MoveX: 100})
	move(t, c, &gamepb.ReqBattleInput{Seq: 1, MoveX: -100})
	observed := false
	for range 15 {
		x, y := frame(t, c), frame(t, d)
		if x.InputAck == 2 && y.Tick > before.Tick && fighter(y).X > fighter(before).X {
			observed = true
			break
		}
	}
	if !observed {
		t.Fatal("另一个玩家没有收到正确的移动")
	}
	_ = a.Close()
	rejoined, uid := openLobby(t, second, "first")
	resume := info(t, rejoined, 2)
	if uid != id || resume.Status.MatchId != left.Status.MatchId {
		t.Fatal("未恢复原局")
	}
	back := frame(t, connectBattle(t, resume))
	if back.Tick <= before.Tick || back.InputAck != 0 || fighter(back).X <= fighter(before).X {
		t.Fatal("恢复快照错误")
	}
	leave := lobby(t, rejoined, 3, &gamepb.ReqMatch{Action: gamepb.MatchAction_LEAVE, MatchId: left.Status.MatchId})
	if leave.Phase != gamepb.MatchPhase_IDLE {
		t.Fatal(leave)
	}
	if again := info(t, rejoined, 4); again.Status.Phase != gamepb.MatchPhase_IDLE || len(again.Ticket) != 0 {
		t.Fatal("弃权后仍能入场")
	}
	for range 15 {
		if fighter(frame(t, d)).Hp == 0 {
			t.Log("跨网关匹配、58 个 AI 补位、移动同步、断线恢复和弃权通过")
			return
		}
	}
	t.Fatal("退出后玩家仍存活")
}
