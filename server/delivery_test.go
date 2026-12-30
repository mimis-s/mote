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
	"github.com/mimis-s/mote/server/internal/player"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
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
			a := login(first)
			publish(81)
			wait(81)
			b := login(second)
			must(t, a.SetReadDeadline(time.Now().Add(2*time.Second)))
			if _, _, err = a.ReadMessage(); !websocket.IsCloseError(err, 4001) {
				t.Fatal(err)
			}
			publish(82)
			wait(82)
			must(t, b.UnderlyingConn().Close())
			c := login(first)
			publish(83)
			wait(83)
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
			d := login(second)
			publish(86)
			if out := signOut(t, d, 2); out.GetLoggedOut() == nil {
				t.Fatal(out)
			}
			wait(85)
			wait(86)
			files, err := filepath.Glob(filepath.Join(dir, "players", "notice_*.json"))
			must(t, err)
			if len(files) != 6 {
				t.Fatal(files)
			}
			t.Log("在线、顶号、重连、重复、离线、登录和登出交接共 7 次投递，6 条唯一通知，失败流为空")
		})
	}
}
