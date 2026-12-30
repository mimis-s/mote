package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/gorilla/websocket"
	"github.com/mimis-s/mote/server/internal/bootstrap"
	"github.com/mimis-s/mote/server/internal/gen/gamepb"
	"google.golang.org/protobuf/proto"
)

// 模拟另一写入者修改存档。重登和顶号后复用同一个 Player 实例，战斗不能沿用旧属性。
func TestAttackAfterHandoff(t *testing.T) {
	t.Setenv("MOTE_NATS_URL", "")
	t.Setenv("MOTE_RPC_TLS_DIR", "")
	t.Setenv("MOTE_SERVICES", "")
	ws := address(t)
	cfg := configFile(t, ws, "")
	node, err := bootstrap.Build([]string{"--mode", "standalone", "--config", cfg})
	must(t, err)
	must(t, node.Start(context.Background()))
	defer node.Stop(context.Background())
	path := filepath.Join(filepath.Dir(cfg), "players", "player_power.json")
	var id string
	var conn *websocket.Conn
	for _, attack := range []int32{20, 35, 45} {
		if conn != nil {
			data, err := os.ReadFile(path)
			must(t, err)
			var record map[string]json.RawMessage
			must(t, json.Unmarshal(data, &record))
			record["Attack"], err = json.Marshal(attack)
			must(t, err)
			data, err = json.Marshal(record)
			must(t, err)
			must(t, os.WriteFile(path, data, 0600))
			if attack == 35 {
				must(t, conn.UnderlyingConn().Close())
			}
		}
		next, _, err := websocket.DefaultDialer.Dial("ws://"+ws+"/ws/v1", nil)
		must(t, err)
		t.Cleanup(func() { _ = next.Close() })
		profile := account(t, next, 1, "power").GetProfile()
		if profile.GetAttack() != attack || id != "" && profile.PlayerId != id {
			t.Fatal(profile)
		}
		id = profile.PlayerId
		rounds := challenge(t, next, 2, 1).GetResult().GetRounds()
		if len(rounds) == 0 || rounds[0].EnemyHp != 60-attack {
			t.Fatalf("攻击力 %d，实际战斗 %v", attack, rounds)
		}
		conn = next
	}
}

func resume(t *testing.T, c *websocket.Conn, name, epoch string) *gamepb.ServerEnvelope {
	t.Helper()
	return send(t, c, &gamepb.ClientEnvelope{Version: 1, Seq: 1, Body: &gamepb.ClientEnvelope_Login{
		Login: &gamepb.AccountLogin{Account: name, SessionEpoch: &epoch},
	}})
}

// Ping/Pong 与业务请求在同一连接上传输，不能消耗业务序号或恢复过期的归属。
func checkHeartbeat(t *testing.T, c *websocket.Conn, cache *miniredis.Miniredis) {
	t.Helper()
	defer c.Close()
	var pong string
	c.SetPongHandler(func(data string) error {
		pong = data
		return nil
	})
	ping := func(payload string) {
		t.Helper()
		must(t, c.WriteControl(websocket.PingMessage, []byte(payload), time.Now().Add(time.Second)))
	}
	ping("before")
	login := account(t, c, 1, "idle_player")
	if pong != "before" || login.GetProfile() == nil {
		t.Fatal("登录前心跳干扰了登录")
	}
	key := "mote:online:" + login.GetProfile().PlayerId
	epochKey := "{" + key + "}:epoch"
	if cache != nil {
		cache.SetTTL(key, time.Minute)
		cache.SetTTL(epochKey, time.Minute)
	}
	ping("idle")
	// 用重复序号读取排在 Pong 后的响应。此请求在会话校验前已被拒绝，不会自行续期。
	if got := challenge(t, c, 1, 1); got.GetError().GetCode() != "BAD_SEQUENCE" || pong != "idle" {
		t.Fatal("心跳没有原样回复 Pong 或改变了业务序号")
	}
	if cache != nil {
		if cache.TTL(key) != 180*time.Second || cache.TTL(epochKey) != 300*time.Second {
			t.Fatal("心跳未同时续期在线归属和重连代次")
		}
	}
	if got := challenge(t, c, 2, 1); !got.GetResult().GetWon() {
		t.Fatal("心跳后无法继续挑战", got)
	}
	if cache == nil {
		return
	}
	// 模拟漏掉顶号广播。旧连接不能靠心跳续期新连接，更不能覆盖其归属。
	must(t, cache.Set(key, "replacement"))
	cache.SetTTL(key, time.Minute)
	cache.SetTTL(epochKey, time.Minute)
	ping("stale")
	must(t, c.SetReadDeadline(time.Now().Add(3*time.Second)))
	if _, _, err := c.ReadMessage(); !websocket.IsCloseError(err, 4001) || pong != "idle" {
		t.Fatalf("失效连接未被心跳拒绝: %v", err)
	}
	if got, err := cache.Get(key); err != nil || got != "replacement" ||
		cache.TTL(key) != time.Minute || cache.TTL(epochKey) != time.Minute {
		t.Fatal("旧连接心跳改变了新会话的归属或有效期")
	}
}

// 在同一组真实服务上反复交接连接，只有当前会话可以挑战。单点的两个地址相同。
func checkSessionHandoff(t *testing.T, dial func(string) *websocket.Conn, first, second string, cache *miniredis.Miniredis) {
	t.Helper()
	const name = "handoff"
	conn := dial(first)
	initial := account(t, conn, 1, name)
	profile := initial.GetProfile()
	epoch := initial.SessionEpoch
	if profile.GetPlayerId() == "" || profile.GetAttack() != 20 || len(epoch) != 32 {
		t.Fatal(profile)
	}
	key := "mote:online:" + profile.PlayerId
	token := func() string {
		t.Helper()
		if cache == nil {
			return ""
		}
		v, err := cache.Get(key)
		must(t, err)
		if v == "" || cache.TTL(key) <= 0 {
			t.Fatal("在线令牌或过期时间为空")
		}
		return v
	}
	checkKick := func(c *websocket.Conn) {
		t.Helper()
		must(t, c.SetReadDeadline(time.Now().Add(3*time.Second)))
		if _, _, err := c.ReadMessage(); !websocket.IsCloseError(err, 4001) {
			t.Fatalf("旧连接未被拒绝: %v", err)
		}
	}
	login := func(addr string) *websocket.Conn {
		t.Helper()
		c := dial(addr)
		got := account(t, c, 1, name)
		if !proto.Equal(profile, got.GetProfile()) || got.SessionEpoch == epoch || len(got.SessionEpoch) != 32 {
			t.Fatal("主动登录未换代或资料不一致")
		}
		epoch = got.SessionEpoch
		return c
	}
	reconnect := func(addr string) *websocket.Conn {
		t.Helper()
		c := dial(addr)
		got := resume(t, c, name, epoch)
		if !proto.Equal(profile, got.GetProfile()) || got.SessionEpoch != epoch {
			t.Fatalf("重连未恢复原代次和角色: %s", got.GetError().GetCode())
		}
		return c
	}
	reject := func(addr, stale, code string) {
		t.Helper()
		c := dial(addr)
		defer c.Close()
		got := resume(t, c, name, stale)
		if got.GetError().GetCode() != code || got.GetProfile() != nil || got.SessionEpoch != "" {
			t.Fatalf("旧代次应返回 %s，实际错误 %s", code, got.GetError().GetCode())
		}
		if challenge(t, c, 2, 1).GetError().GetCode() != "LOGIN_REQUIRED" {
			t.Fatal("旧代次意外获得挑战权限")
		}
	}
	checkBattle := func(c *websocket.Conn) {
		t.Helper()
		got := challenge(t, c, 2, 1)
		rounds := got.GetResult().GetRounds()
		if len(rounds) != 3 || rounds[0].EnemyHp != 60-profile.Attack {
			t.Fatalf("角色资料与战斗不一致: %v %v", profile, got)
		}
	}
	const cycles = 8
	for i := 0; i < cycles; i++ {
		// 直接关闭 TCP，不等待旧网关清理，立即改连另一台。
		old := token()
		must(t, conn.UnderlyingConn().Close())
		conn = reconnect(second)
		if cache != nil && token() == old {
			t.Fatal("断线重连复用了旧令牌")
		}
		checkBattle(conn)

		// 保持旧连接在线完成顶号，再重放旧通知，验证清理不会影响新连接。
		old = token()
		previous := epoch
		next := login(first)
		checkKick(conn)
		if cache != nil {
			if token() == old {
				t.Fatal("顶号复用了旧令牌")
			}
			cache.Publish("mote:online:kick", old)
		}
		active := token()
		reject(second, previous, "SESSION_REPLACED")
		if token() != active {
			t.Fatal("旧代次重连改变了新设备的归属")
		}
		checkBattle(next)
		conn = next
	}
	t.Logf("断线重连、顶号及旧代次拒绝各 %d 次，角色编号、属性和战斗结果一致", cycles)
	if cache != nil {
		// 模拟令牌被替换但旧网关漏收通知，下一次上行必须被拒绝。
		const newer = "replacement"
		must(t, cache.Set(key, newer))
		req := &gamepb.ClientEnvelope{Version: 1, Seq: 3, Body: &gamepb.ClientEnvelope_Challenge{Challenge: &gamepb.Challenge{Stage: 1}}}
		data, err := proto.Marshal(req)
		must(t, err)
		must(t, conn.WriteMessage(websocket.BinaryMessage, data))
		checkKick(conn)
		if got, err := cache.Get(key); err != nil || got != newer {
			t.Fatalf("旧会话误清理新归属: %q %v", got, err)
		}
		conn = login(second)
		checkBattle(conn)
	}
	if out := signOut(t, conn, 3); out.GetLoggedOut() == nil {
		t.Fatal(out)
	}
	if cache != nil && cache.Exists(key) {
		t.Fatal("登出后在线令牌未清理")
	}
	if got := challenge(t, conn, 4, 1); got.GetError().GetCode() != "LOGIN_REQUIRED" {
		t.Fatal(got)
	}
	reject(first, epoch, "SESSION_EXPIRED")
	reject(first, "", "SESSION_EXPIRED")
	// 旧设备断网期间无法收到 4001。新设备登录后，即使也已断开，旧设备仍不可接管。
	a := login(first)
	stale := epoch
	must(t, a.UnderlyingConn().Close())
	b := login(second)
	reject(first, stale, "SESSION_REPLACED")
	checkBattle(b)
	must(t, b.UnderlyingConn().Close())
	reject(first, stale, "SESSION_REPLACED")
	c := reconnect(first)
	checkBattle(c)
	if signOut(t, c, 3).GetLoggedOut() == nil {
		t.Fatal("重连后登出失败")
	}
}
