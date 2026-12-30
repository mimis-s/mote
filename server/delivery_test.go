package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/gorilla/websocket"
	"github.com/mimis-s/mote/framework/event"
	"github.com/mimis-s/mote/internal/testkit"
	"github.com/mimis-s/mote/server/internal/bootstrap"
	"github.com/mimis-s/mote/server/internal/gen/gamepb"
	"github.com/mimis-s/mote/server/internal/player"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"
)

// 仅第一台网关消费 JetStream，确保登录第二台时一定经过跨网关转交。
func TestPlayerDelivery(t *testing.T) {
	for _, mode := range []string{"standalone", "cluster"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("MOTE_SERVICES", "")
			t.Setenv("MOTE_NATS_URL", "")
			t.Setenv("MOTE_RPC_TLS_DIR", "")
			url := testkit.NATS(t)
			first := address(t)
			second, redis := first, ""
			args := []string{"--mode", mode}
			var dir string
			var cache *miniredis.Miniredis
			if mode == "cluster" {
				cache = miniredis.RunT(t)
				redis = cache.Addr()
				dirs := credentialsFor(t)
				t.Setenv("MOTE_RPC_TLS_DIR", dirs["player"])
				dir = startService(t, "player", redis, "")
				t.Setenv("MOTE_RPC_TLS_DIR", dirs["gateway"])
				second = address(t)
				startService(t, "gateway", redis, second)
				args = append(args, "--services", "gateway")
			}
			cfg := configFile(t, first, redis)
			if dir == "" {
				dir = filepath.Dir(cfg)
			}
			raw, err := os.ReadFile(cfg)
			must(t, err)
			must(t, os.WriteFile(cfg, append(raw, []byte("mq: {namespace: game.test, replicas: 1, retry_delay: 50ms, attempts: 20}\n")...), 0600))
			t.Setenv("MOTE_NATS_URL", url)
			node, err := bootstrap.Build(append(args, "--config", cfg))
			must(t, err)
			ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
			defer cancel()
			must(t, node.Start(ctx))
			defer node.Stop(context.Background())
			nc, err := nats.Connect(url)
			must(t, err)
			defer nc.Close()
			js, err := jetstream.New(nc)
			must(t, err)
			target, err := js.Stream(ctx, "game-test_TARGET")
			must(t, err)
			failed, err := js.Stream(ctx, "game-test_FAILED")
			must(t, err)
			var id int64
			login := func(addr string) *websocket.Conn {
				conn, _, err := websocket.DefaultDialer.Dial("ws://"+addr+"/ws/v1", nil)
				must(t, err)
				t.Cleanup(func() { _ = conn.Close() })
				profile := account(t, conn, 1, "courier").GetProfile()
				n, err := strconv.ParseInt(profile.GetPlayerId(), 10, 64)
				must(t, err)
				if id != 0 && n != id {
					t.Fatal("角色发生变化")
				}
				id = n
				return conn
			}
			publish := func(seq int64) {
				data, err := event.Encode(player.PlayerNotice{Account: "courier", Text: fmt.Sprint("消息", seq)})
				must(t, err)
				body, err := json.Marshal(event.Message{ID: seq, PlayerID: id, Name: "PlayerNotice", Data: data})
				must(t, err)
				// 不设置 Nats-Msg-Id，让重复投递真正进入业务处理。
				_, err = js.Publish(ctx, "game.test.target.reliable.PlayerNotice", body)
				must(t, err)
			}
			wait := func(seq int64) {
				t.Helper()
				for {
					info, err := target.Info(ctx)
					must(t, err)
					if info.State.Msgs == 0 {
						break
					}
					time.Sleep(10 * time.Millisecond)
				}
				info, err := failed.Info(ctx)
				must(t, err)
				if info.State.Msgs != 0 {
					t.Fatal("通知进入失败流", seq)
				}
				body, err := os.ReadFile(filepath.Join(dir, "players", fmt.Sprintf("notice_%d_%d.json", id, seq)))
				must(t, err)
				var saved struct {
					PlayerID int64  // 收件人。
					EventID  int64  // 事件唯一编号。
					Text     string // 原始通知。
				}
				must(t, json.Unmarshal(body, &saved))
				if saved.PlayerID != id || saved.EventID != seq || saved.Text != fmt.Sprint("消息", seq) {
					t.Fatal(saved)
				}
			}
			expect := func(c *websocket.Conn, eventID int64) {
				t.Helper()
				out := receive(t, c, 0)
				n := out.GetNotice()
				if n.GetEventId() != fmt.Sprint(eventID) || n.GetText() != fmt.Sprint("消息", eventID) || out.SessionEpoch != "" {
					t.Fatalf("期望通知 %d，收到 %v", eventID, out)
				}
			}
			ack := func(c *websocket.Conn, eventID int64) {
				t.Helper()
				raw, err := proto.Marshal(&gamepb.ClientEnvelope{Version: 1, Body: &gamepb.ClientEnvelope_NoticeAck{
					NoticeAck: &gamepb.NoticeAck{EventId: fmt.Sprint(eventID)},
				}})
				must(t, err)
				must(t, c.WriteMessage(websocket.BinaryMessage, raw))
			}
			a := login(first)
			publish(81)
			wait(81)
			expect(a, 81)
			// 未确认时被顶号，旧连接的在途通知必须交给新连接。
			b := login(second)
			must(t, a.SetReadDeadline(time.Now().Add(2*time.Second)))
			if _, _, err = a.ReadMessage(); !websocket.IsCloseError(err, 4001) {
				t.Fatal(err)
			}
			expect(b, 81)
			ack(b, 81)
			publish(82)
			wait(82)
			expect(b, 82)
			ack(b, 83) // 不允许提前确认其他编号。
			if got := challenge(t, b, 2, 4); got.GetError().GetCode() != "INVALID_ARGUMENT" {
				t.Fatal("等待回执时应继续处理业务请求", got)
			}
			must(t, b.UnderlyingConn().Close())
			c := login(first)
			expect(c, 82)
			publish(83)
			wait(83)
			ack(c, 83)
			ack(c, 82)
			expect(c, 83)
			ack(c, 82)
			ack(c, 83)
			ack(c, 83)
			publish(83)
			wait(83)
			if out := signOut(t, c, 2); out.GetLoggedOut() == nil {
				t.Fatal(out)
			}
			if cache != nil {
				key := fmt.Sprintf("mote:online:%d", id)
				if cache.Exists(key) {
					t.Fatal("登出后仍残留在线归属")
				}
				// 归属不可辨识时禁止当作离线执行。恢复后以同一事件编号完成。
				must(t, cache.Set(key, "unknown"))
				publish(84)
				time.Sleep(150 * time.Millisecond)
				info, err := target.Info(ctx)
				must(t, err)
				if info.State.Msgs != 1 {
					t.Fatal("归属未知时提前确认")
				}
				cache.Del(key)
			} else {
				publish(84)
			}
			wait(84)
			publish(85)
			wait(85)
			d := login(second)
			expect(d, 84)
			publish(86)
			wait(86)
			ack(d, 84)
			expect(d, 85)
			ack(d, 85)
			expect(d, 86)
			ack(d, 86)
			if out := signOut(t, d, 2); out.GetLoggedOut() == nil {
				t.Fatal(out)
			}
			e := login(first)
			// 重投已确认的通知，下一条新通知必须直接到达。
			publish(85)
			wait(85)
			publish(87)
			wait(87)
			expect(e, 87)
			ack(e, 87)
			if out := signOut(t, e, 2); out.GetLoggedOut() == nil {
				t.Fatal(out)
			}
			files, err := filepath.Glob(filepath.Join(dir, "players", "notice_*.json"))
			must(t, err)
			if len(files) != 7 {
				t.Fatal(files)
			}
			for _, file := range files {
				_, err := os.Stat(file + ".ack")
				must(t, err)
			}
			t.Log("在线推送、顶号交接、断线补发、无效回执、离线积压与重复投递通过")
		})
	}
}
