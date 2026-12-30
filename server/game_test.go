package main

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/gorilla/websocket"
	"github.com/mimis-s/mote/server/internal/bootstrap"
	"github.com/mimis-s/mote/server/internal/gen/gamepb"
	"google.golang.org/protobuf/proto"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func address(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	addr := ln.Addr().String()
	must(t, ln.Close())
	return addr
}

// 校验仓库中的示例配置和服务声明。只构建节点，不连接开发环境的 Redis。
func TestExampleConfigs(t *testing.T) {
	t.Setenv("MOTE_NATS_URL", "")
	t.Setenv("MOTE_SERVICES", "")
	t.Setenv("MOTE_RPC_TLS_DIR", "")
	for _, name := range []string{"standalone", "battle", "match", "player", "gateway"} {
		t.Run(name, func(t *testing.T) {
			args := []string{"--config", filepath.Join("config", name+".yaml")}
			if name == "standalone" {
				args = append(args, "--mode", "standalone")
			} else {
				args = append(args, "--mode", "cluster", "--services", name)
			}
			node, err := bootstrap.Build(args)
			must(t, err)
			must(t, node.Stop(context.Background()))
		})
	}
}

func configFile(t *testing.T, ws, redis string) string {
	t.Helper()
	// 双网关反复重连时减少子进程日志，避免管道被逐次登录的日志填满。
	dir := t.TempDir()
	data := fmt.Sprintf("logger: {level: warn}\nplayer: {directory: %q}\n", filepath.ToSlash(filepath.Join(dir, "players")))
	if ws != "" {
		data += "gateway: {listen: '" + ws + "'}\n"
	}
	if redis == "" {
		data += "registry: {}\n"
	} else {
		endpoint := address(t)
		_, port, err := net.SplitHostPort(endpoint)
		must(t, err)
		data += fmt.Sprintf("registry: {endpoint: '%s', redis: {addrs: ['%s']}}\nrpc: {port: %s}\n", endpoint, redis, port)
	}
	path := filepath.Join(dir, "node.yaml")
	must(t, os.WriteFile(path, []byte(data), 0600))
	return path
}

// 每个进程只能启动一个发号器，集群用例为其他服务分别启动子进程。
func TestServiceProcess(t *testing.T) {
	service := os.Getenv("MOTE_GAME_TEST_SERVICE")
	if service == "" {
		t.Skip("由三进程用例启动")
	}
	node, err := bootstrap.Build([]string{"--mode", "cluster", "--services", service, "--config", os.Getenv("MOTE_GAME_TEST_FILE")})
	must(t, err)
	must(t, node.Start(context.Background()))
	fmt.Println("SERVICE_READY")
	_, _ = io.Copy(io.Discard, os.Stdin)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	must(t, node.Stop(ctx))
}

func startService(t *testing.T, service, redis, ws string) string {
	t.Helper()
	dir, _ := launchService(t, service, redis, ws)
	return dir
}

func launchService(t *testing.T, service, redis, ws string) (string, func()) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestServiceProcess$")
	path := configFile(t, ws, redis)
	cmd.Env = append(os.Environ(), "MOTE_GAME_TEST_SERVICE="+service, "MOTE_GAME_TEST_FILE="+path)
	cmd.Stderr = os.Stderr
	in, err := cmd.StdinPipe()
	must(t, err)
	out, err := cmd.StdoutPipe()
	must(t, err)
	must(t, cmd.Start())
	stop := sync.OnceFunc(func() {
		_ = in.Close()
		_, _ = io.Copy(io.Discard, out)
		if err := cmd.Wait(); err != nil {
			t.Errorf("%s 退出失败: %v", service, err)
		}
	})
	t.Cleanup(stop)
	scan := bufio.NewScanner(out)
	for scan.Scan() {
		if scan.Text() == "SERVICE_READY" {
			return filepath.Dir(path), stop
		}
		t.Log(scan.Text())
	}
	t.Fatalf("%s 未能启动: %v", service, scan.Err())
	return "", nil
}

func challenge(t *testing.T, conn *websocket.Conn, seq, stage uint32) *gamepb.RespEnvelope {
	t.Helper()
	req := &gamepb.ReqEnvelope{Version: 1, Seq: seq}
	req.Body = &gamepb.ReqEnvelope_Challenge{Challenge: &gamepb.ReqChallenge{Stage: stage}}
	return send(t, conn, req)
}

func send(t *testing.T, conn *websocket.Conn, req *gamepb.ReqEnvelope) *gamepb.RespEnvelope {
	t.Helper()
	raw, err := proto.Marshal(req)
	must(t, err)
	must(t, conn.WriteMessage(websocket.BinaryMessage, raw))
	return receive(t, conn, req.Seq)
}

func receive(t *testing.T, conn *websocket.Conn, seq uint32) *gamepb.RespEnvelope {
	t.Helper()
	must(t, conn.SetReadDeadline(time.Now().Add(15*time.Second)))
	kind, raw, err := conn.ReadMessage()
	must(t, err)
	resp := new(gamepb.RespEnvelope)
	must(t, proto.Unmarshal(raw, resp))
	if kind != websocket.BinaryMessage || resp.Ack != seq || resp.Version != 1 {
		t.Fatal(resp)
	}
	return resp
}

func account(t *testing.T, c *websocket.Conn, seq uint32, name string) *gamepb.RespEnvelope {
	t.Helper()
	return send(t, c, &gamepb.ReqEnvelope{Version: 1, Seq: seq, Body: &gamepb.ReqEnvelope_Login{Login: &gamepb.ReqLogin{Account: name}}})
}

func signOut(t *testing.T, c *websocket.Conn, seq uint32) *gamepb.RespEnvelope {
	t.Helper()
	return send(t, c, &gamepb.ReqEnvelope{Version: 1, Seq: seq, Body: &gamepb.ReqEnvelope_Logout{Logout: &gamepb.ReqLogout{}}})
}

func checkAccounts(t *testing.T, a, b *websocket.Conn) {
	if got := account(t, a, 1, "../bad"); got.GetError().GetCode() != "INVALID_ARGUMENT" {
		t.Fatal(got)
	}
	profile := account(t, a, 2, "Hero_1").GetProfile()
	if profile.GetAccount() != "hero_1" || profile.GetAttack() != 20 || profile.GetPlayerId() == "" {
		t.Fatal(profile)
	}
	if got := challenge(t, a, 3, 1); !got.GetResult().GetWon() {
		t.Fatal(got)
	}
	if got := account(t, b, 1, "hero_1"); !proto.Equal(got.GetProfile(), profile) {
		t.Fatal(got)
	}
	must(t, a.SetReadDeadline(time.Now().Add(3*time.Second)))
	if _, _, err := a.ReadMessage(); !websocket.IsCloseError(err, 4001) {
		t.Fatalf("未收到顶号通知: %v", err)
	}
	if got := challenge(t, b, 2, 1); !got.GetResult().GetWon() {
		t.Fatal(got)
	}
	if got := signOut(t, b, 3); got.GetLoggedOut() == nil {
		t.Fatal(got)
	}
	if got := challenge(t, b, 4, 1); got.GetError().GetCode() != "LOGIN_REQUIRED" {
		t.Fatal(got)
	}
	if got := signOut(t, b, 5); got.GetError().GetCode() != "LOGIN_REQUIRED" {
		t.Fatal(got)
	}
	if got := account(t, b, 6, "HERO_1"); !proto.Equal(got.GetProfile(), profile) {
		t.Fatal(got)
	}
	must(t, b.Close())
}

func TestAccountRestart(t *testing.T) {
	t.Setenv("MOTE_NATS_URL", "")
	t.Setenv("MOTE_RPC_TLS_DIR", "")
	t.Setenv("MOTE_SERVICES", "")
	addr := address(t)
	cfg := configFile(t, addr, "")
	var original *gamepb.RespLogin
	for run := 0; run < 2; run++ {
		node, err := bootstrap.Build([]string{"--mode", "standalone", "--config", cfg})
		must(t, err)
		must(t, node.Start(context.Background()))
		t.Cleanup(func() { _ = node.Stop(context.Background()) })
		dial := func() *websocket.Conn {
			conn, _, err := websocket.DefaultDialer.Dial("ws://"+addr+"/ws/v1", nil)
			must(t, err)
			t.Cleanup(func() { _ = conn.Close() })
			return conn
		}
		if run == 0 {
			// 两个连接同时首次登录，先登录的连接可能在收到响应前就被顶下线。
			a, b := dial(), dial()
			raw, err := proto.Marshal(&gamepb.ReqEnvelope{Version: 1, Seq: 1, Body: &gamepb.ReqEnvelope_Login{Login: &gamepb.ReqLogin{Account: "restart"}}})
			must(t, err)
			for _, c := range []*websocket.Conn{a, b} {
				must(t, c.WriteMessage(websocket.BinaryMessage, raw))
			}
			for _, c := range []*websocket.Conn{a, b} {
				must(t, c.SetReadDeadline(time.Now().Add(8*time.Second)))
				_, data, err := c.ReadMessage()
				if websocket.IsCloseError(err, 4001) {
					continue
				}
				must(t, err)
				reply := new(gamepb.RespEnvelope)
				must(t, proto.Unmarshal(data, reply))
				if reply.GetProfile() == nil || original != nil && !proto.Equal(original, reply.GetProfile()) {
					t.Fatal(reply)
				}
				original = reply.GetProfile()
			}
			if original == nil {
				t.Fatal("没有创建角色")
			}
		} else {
			c := dial()
			if got := account(t, c, 1, "restart"); !proto.Equal(got.GetProfile(), original) {
				t.Fatal(got)
			}
			if got := challenge(t, c, 2, 1); !got.GetResult().GetWon() {
				t.Fatal(got)
			}
		}
		must(t, node.Stop(context.Background()))
	}
}

func TestBusinessLogs(t *testing.T) {
	t.Setenv("MOTE_NATS_URL", "")
	t.Setenv("MOTE_RPC_TLS_DIR", "")
	t.Setenv("MOTE_SERVICES", "")
	dir, ws := t.TempDir(), address(t)
	path := filepath.Join(dir, "game.log")
	cfg := filepath.Join(dir, "game.yaml")
	data := fmt.Sprintf("logger: {level: debug, format: json, file: {path: %q}}\nregistry: {}\ngateway: {listen: %q}\n", filepath.ToSlash(path), ws)
	data += fmt.Sprintf("player: {directory: %q}\n", filepath.ToSlash(dir))
	must(t, os.WriteFile(cfg, []byte(data), 0600))
	node, err := bootstrap.Build([]string{"--mode", "standalone", "--config", cfg})
	must(t, err)
	must(t, node.Start(context.Background()))
	defer node.Stop(context.Background())
	conn, _, err := websocket.DefaultDialer.Dial("ws://"+ws+"/ws/v1", nil)
	must(t, err)
	defer conn.Close()
	login := account(t, conn, 1, "debug_user")
	loss := challenge(t, conn, 2, 3)
	if got := signOut(t, conn, 3); got.GetLoggedOut() == nil {
		t.Fatal(got)
	}
	if got := account(t, conn, 4, "debug_user"); got.GetProfile() == nil {
		t.Fatal(got)
	}
	must(t, node.Stop(context.Background()))

	// 使用完整信封长度验证网关统计，使用战斗编号核对三个服务的同一条调用链。
	challengeSize := proto.Size(&gamepb.ReqEnvelope{Version: 1, Seq: 2,
		Body: &gamepb.ReqEnvelope_Challenge{Challenge: &gamepb.ReqChallenge{Stage: 3}}})
	playerID, err := strconv.ParseInt(login.GetProfile().GetPlayerId(), 10, 64)
	must(t, err)
	requestID, err := strconv.ParseInt(loss.GetResult().GetBattleId(), 10, 64)
	must(t, err)
	file, err := os.Open(path)
	must(t, err)
	defer file.Close()
	seen := map[string]bool{}
	scan := bufio.NewScanner(file)
	for scan.Scan() {
		var line struct {
			Service   string         `json:"service"`    // 日志所属服务。
			PlayerID  int64          `json:"player_id"`  // 会话编号。
			RequestID int64          `json:"request_id"` // 整条调用链的共同编号。
			Protocol  string         `json:"protocol"`   // 实际请求或响应名。
			Bytes     int            `json:"bytes"`      // 网关二进制消息长度。
			Data      map[string]any `json:"data"`       // Player 输出的结构化协议正文。
			Round     int            `json:"round"`      // Battle 结算的回合。
		}
		must(t, json.Unmarshal(scan.Bytes(), &line))
		if line.RequestID != requestID || line.PlayerID != playerID {
			continue
		}
		switch line.Service {
		case "gateway":
			if line.Protocol == "ReqChallenge" {
				seen["上行字节"] = line.Bytes == challengeSize
			} else if line.Protocol == "RespChallenge" {
				seen["下行字节"] = line.Bytes == proto.Size(loss)
			}
		case "player":
			if line.Protocol == "ReqChallenge" {
				seen["上行正文"] = line.Data["stage"] == float64(3)
			} else if line.Protocol == "RespChallenge" {
				rounds, _ := line.Data["rounds"].([]any)
				if len(rounds) == 4 {
					last, _ := rounds[3].(map[string]any)
					seen["下行正文"] = line.Data["won"] == false && last["player_hp"] == float64(0)
				}
			}
		case "battle":
			if line.Round == 4 {
				seen["回合"] = true
			}
		}
	}
	must(t, scan.Err())
	for _, key := range []string{"上行字节", "下行字节", "上行正文", "下行正文", "回合"} {
		if !seen[key] {
			t.Errorf("调用链日志缺失或不匹配: %s", key)
		}
	}
}

// 为三个测试进程分别签发短期身份，只在本次测试的临时目录使用。
func credentialsFor(t *testing.T) map[string]string {
	t.Helper()
	public, key, err := ed25519.GenerateKey(rand.Reader)
	must(t, err)
	now := time.Now()
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test-ca"},
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour), IsCA: true,
		BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	root, err := x509.CreateCertificate(rand.Reader, ca, ca, public, key)
	must(t, err)
	dirs := make(map[string]string)
	for i, name := range []string{"gateway", "player", "match", "battle"} {
		pub, priv, err := ed25519.GenerateKey(rand.Reader)
		must(t, err)
		cert := &x509.Certificate{SerialNumber: big.NewInt(int64(i + 2)), Subject: pkix.Name{CommonName: name},
			NotBefore: ca.NotBefore, NotAfter: ca.NotAfter, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}}
		leaf, err := x509.CreateCertificate(rand.Reader, cert, ca, pub, key)
		must(t, err)
		raw, err := x509.MarshalPKCS8PrivateKey(priv)
		must(t, err)
		dirs[name] = t.TempDir()
		for file, block := range map[string]pem.Block{
			"tls.crt": {Type: "CERTIFICATE", Bytes: leaf},
			"tls.key": {Type: "PRIVATE KEY", Bytes: raw},
			"ca.crt":  {Type: "CERTIFICATE", Bytes: root},
		} {
			must(t, os.WriteFile(filepath.Join(dirs[name], file), pem.EncodeToMemory(&block), 0600))
		}
	}
	return dirs
}

func TestGame(t *testing.T) {
	t.Setenv("MOTE_NATS_URL", "")
	for _, scenario := range []string{"standalone", "cluster", "cluster_tls"} {
		t.Run(scenario, func(t *testing.T) {
			t.Setenv("MOTE_RPC_TLS_DIR", "")
			t.Setenv("MOTE_SERVICES", "")
			ws, redis := address(t), ""
			var cache *miniredis.Miniredis
			second := ws
			mode := scenario
			var dirs map[string]string
			if scenario == "cluster_tls" {
				mode = "cluster"
				dirs = credentialsFor(t)
			}
			args := []string{"--mode", mode}
			if mode == "cluster" {
				cache = miniredis.RunT(t)
				redis = cache.Addr()
				t.Setenv("MOTE_RPC_TLS_DIR", dirs["battle"])
				startService(t, "battle", redis, "")
				t.Setenv("MOTE_RPC_TLS_DIR", dirs["player"])
				startService(t, "player", redis, "")
				t.Setenv("MOTE_RPC_TLS_DIR", dirs["gateway"])
				second = address(t)
				startService(t, "gateway", redis, second)
				args = append(args, "--services", "gateway")
			}
			node, err := bootstrap.Build(append(args, "--config", configFile(t, ws, redis)))
			must(t, err)
			must(t, node.Start(context.Background()))
			stop := func() error {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				return node.Stop(ctx)
			}
			defer stop()
			dial := func(addr string) *websocket.Conn {
				conn, _, err := websocket.DefaultDialer.Dial("ws://"+addr+"/ws/v1", nil)
				must(t, err)
				t.Cleanup(func() { _ = conn.Close() })
				return conn
			}
			conn := dial(ws)
			if got := challenge(t, conn, 1, 1); got.GetError().GetCode() != "LOGIN_REQUIRED" {
				t.Fatal(got)
			}
			login := account(t, conn, 2, "player_1")
			id, err := strconv.ParseInt(login.GetProfile().GetPlayerId(), 10, 64)
			if err != nil || id <= 0 || login.GetProfile().Attack != 20 {
				t.Fatal(login)
			}
			if got := challenge(t, conn, 2, 1); got.GetError().GetCode() != "BAD_SEQUENCE" {
				t.Fatal(got)
			}
			if got := account(t, conn, 3, "player_1"); got.GetError().GetCode() != "ALREADY_LOGGED_IN" {
				t.Fatal(got)
			}
			if got := challenge(t, conn, 4, 4); got.GetError().GetCode() != "INVALID_ARGUMENT" {
				t.Fatal(got)
			}
			win := challenge(t, conn, 5, 1)
			result := win.GetResult()
			if !result.GetWon() || result.BattleId == "" || result.Stage != 1 || len(result.Rounds) != 3 || result.Rounds[2].EnemyHp != 0 || result.Rounds[2].PlayerHp != 70 {
				t.Fatal(win)
			}
			loss := challenge(t, conn, 6, 3)
			last := loss.GetResult()
			if last == nil || last.Won || last.BattleId == result.BattleId || len(last.Rounds) != 4 || last.Rounds[3].PlayerHp != 0 {
				t.Fatal(loss)
			}
			other := dial(ws)
			if got := account(t, other, 1, "player_2"); got.GetProfile() == nil || got.GetProfile().PlayerId == login.GetProfile().PlayerId {
				t.Fatal(got)
			}
			must(t, other.Close())
			checkAccounts(t, dial(ws), dial(second))
			checkHeartbeat(t, dial(ws), cache)
			checkSessionHandoff(t, dial, ws, second, cache)
			for _, bad := range []struct {
				kind int // WebSocket 帧类型。
				code int // 预期的关闭状态码。
			}{{websocket.TextMessage, websocket.CloseUnsupportedData}, {websocket.BinaryMessage, websocket.CloseInvalidFramePayloadData}} {
				malformed := dial(ws)
				must(t, malformed.WriteMessage(bad.kind, []byte{0xff}))
				must(t, malformed.SetReadDeadline(time.Now().Add(3*time.Second)))
				if _, _, err := malformed.ReadMessage(); !websocket.IsCloseError(err, bad.code) {
					t.Fatal(err)
				}
			}
			must(t, stop())
			if cache != nil && cache.Exists("mote:online:"+login.GetProfile().PlayerId) {
				t.Fatal("停服后仍残留在线归属")
			}
			must(t, conn.SetReadDeadline(time.Now().Add(time.Second)))
			if _, _, err := conn.ReadMessage(); err == nil || os.IsTimeout(err) {
				t.Fatalf("停服未关闭连接: %v", err)
			}
		})
	}
}
