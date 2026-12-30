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
	t.Setenv("MOTE_SERVICES", "")
	t.Setenv("MOTE_RPC_TLS_DIR", "")
	for _, name := range []string{"standalone", "battle", "player", "gateway"} {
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
	data := "logger: {}\n"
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
	path := filepath.Join(t.TempDir(), "node.yaml")
	must(t, os.WriteFile(path, []byte(data), 0600))
	return path
}

// 每个进程只能启动一个发号器，集群用例为 Player 和 Battle 各启动一个子进程。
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

func startService(t *testing.T, service, redis string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestServiceProcess$")
	cmd.Env = append(os.Environ(), "MOTE_GAME_TEST_SERVICE="+service, "MOTE_GAME_TEST_FILE="+configFile(t, "", redis))
	cmd.Stderr = os.Stderr
	in, err := cmd.StdinPipe()
	must(t, err)
	out, err := cmd.StdoutPipe()
	must(t, err)
	must(t, cmd.Start())
	t.Cleanup(func() {
		_ = in.Close()
		_, _ = io.Copy(io.Discard, out)
		if err := cmd.Wait(); err != nil {
			t.Errorf("%s 退出失败: %v", service, err)
		}
	})
	scan := bufio.NewScanner(out)
	for scan.Scan() {
		if scan.Text() == "SERVICE_READY" {
			return
		}
		t.Log(scan.Text())
	}
	t.Fatalf("%s 未能启动: %v", service, scan.Err())
}

func exchange(t *testing.T, conn *websocket.Conn, seq, stage uint32) *gamepb.ServerEnvelope {
	t.Helper()
	req := &gamepb.ClientEnvelope{Version: 1, Seq: seq}
	if stage == 0 {
		req.Body = &gamepb.ClientEnvelope_GuestLogin{GuestLogin: &gamepb.GuestLogin{}}
	} else {
		req.Body = &gamepb.ClientEnvelope_Challenge{Challenge: &gamepb.Challenge{Stage: stage}}
	}
	raw, err := proto.Marshal(req)
	must(t, err)
	must(t, conn.WriteMessage(websocket.BinaryMessage, raw))
	must(t, conn.SetReadDeadline(time.Now().Add(8*time.Second)))
	kind, raw, err := conn.ReadMessage()
	must(t, err)
	resp := new(gamepb.ServerEnvelope)
	must(t, proto.Unmarshal(raw, resp))
	if kind != websocket.BinaryMessage || resp.Ack != seq || resp.Version != 1 {
		t.Fatal(resp)
	}
	return resp
}

func TestBusinessLogs(t *testing.T) {
	t.Setenv("MOTE_RPC_TLS_DIR", "")
	t.Setenv("MOTE_SERVICES", "")
	dir, ws := t.TempDir(), address(t)
	path := filepath.Join(dir, "game.log")
	cfg := filepath.Join(dir, "game.yaml")
	data := fmt.Sprintf("logger: {level: debug, format: json, file: {path: %q}}\nregistry: {}\ngateway: {listen: %q}\n", filepath.ToSlash(path), ws)
	must(t, os.WriteFile(cfg, []byte(data), 0600))
	node, err := bootstrap.Build([]string{"--mode", "standalone", "--config", cfg})
	must(t, err)
	must(t, node.Start(context.Background()))
	defer node.Stop(context.Background())
	conn, _, err := websocket.DefaultDialer.Dial("ws://"+ws+"/ws/v1", nil)
	must(t, err)
	defer conn.Close()
	login := exchange(t, conn, 1, 0)
	loss := exchange(t, conn, 2, 3)
	must(t, node.Stop(context.Background()))

	// 使用完整信封长度验证网关统计，使用战斗编号核对三个服务的同一条调用链。
	challengeSize := proto.Size(&gamepb.ClientEnvelope{Version: 1, Seq: 2,
		Body: &gamepb.ClientEnvelope_Challenge{Challenge: &gamepb.Challenge{Stage: 3}}})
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
			if line.Protocol == "Challenge" {
				seen["上行字节"] = line.Bytes == challengeSize
			} else if line.Protocol == "BattleResult" {
				seen["下行字节"] = line.Bytes == proto.Size(loss)
			}
		case "player":
			if line.Protocol == "Challenge" {
				seen["上行正文"] = line.Data["stage"] == float64(3)
			} else if line.Protocol == "BattleResult" {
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
	for i, name := range []string{"gateway", "player", "battle"} {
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
	for _, scenario := range []string{"standalone", "cluster", "cluster_tls"} {
		t.Run(scenario, func(t *testing.T) {
			t.Setenv("MOTE_RPC_TLS_DIR", "")
			t.Setenv("MOTE_SERVICES", "")
			ws, redis := address(t), ""
			mode := scenario
			var dirs map[string]string
			if scenario == "cluster_tls" {
				mode = "cluster"
				dirs = credentialsFor(t)
			}
			args := []string{"--mode", mode}
			if mode == "cluster" {
				redis = miniredis.RunT(t).Addr()
				t.Setenv("MOTE_RPC_TLS_DIR", dirs["battle"])
				startService(t, "battle", redis)
				t.Setenv("MOTE_RPC_TLS_DIR", dirs["player"])
				startService(t, "player", redis)
				t.Setenv("MOTE_RPC_TLS_DIR", dirs["gateway"])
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
			dial := func() *websocket.Conn {
				conn, _, err := websocket.DefaultDialer.Dial("ws://"+ws+"/ws/v1", nil)
				must(t, err)
				t.Cleanup(func() { _ = conn.Close() })
				return conn
			}
			conn := dial()
			if got := exchange(t, conn, 1, 1); got.GetError().GetCode() != "LOGIN_REQUIRED" {
				t.Fatal(got)
			}
			login := exchange(t, conn, 2, 0)
			id, err := strconv.ParseInt(login.GetProfile().GetPlayerId(), 10, 64)
			if err != nil || id <= 0 || login.GetProfile().Attack != 20 {
				t.Fatal(login)
			}
			if got := exchange(t, conn, 2, 1); got.GetError().GetCode() != "BAD_SEQUENCE" {
				t.Fatal(got)
			}
			if got := exchange(t, conn, 3, 0); got.GetError().GetCode() != "ALREADY_LOGGED_IN" {
				t.Fatal(got)
			}
			if got := exchange(t, conn, 4, 4); got.GetError().GetCode() != "INVALID_ARGUMENT" {
				t.Fatal(got)
			}
			win := exchange(t, conn, 5, 1)
			result := win.GetResult()
			if !result.GetWon() || result.BattleId == "" || result.Stage != 1 || len(result.Rounds) != 3 || result.Rounds[2].EnemyHp != 0 || result.Rounds[2].PlayerHp != 70 {
				t.Fatal(win)
			}
			loss := exchange(t, conn, 6, 3)
			last := loss.GetResult()
			if last == nil || last.Won || last.BattleId == result.BattleId || len(last.Rounds) != 4 || last.Rounds[3].PlayerHp != 0 {
				t.Fatal(loss)
			}
			other := dial()
			if got := exchange(t, other, 1, 0); got.GetProfile() == nil || got.GetProfile().PlayerId == login.GetProfile().PlayerId {
				t.Fatal(got)
			}
			must(t, other.Close())
			for _, bad := range []struct {
				kind int // WebSocket 帧类型。
				code int // 预期的关闭状态码。
			}{{websocket.TextMessage, websocket.CloseUnsupportedData}, {websocket.BinaryMessage, websocket.CloseInvalidFramePayloadData}} {
				malformed := dial()
				must(t, malformed.WriteMessage(bad.kind, []byte{0xff}))
				must(t, malformed.SetReadDeadline(time.Now().Add(3*time.Second)))
				if _, _, err := malformed.ReadMessage(); !websocket.IsCloseError(err, bad.code) {
					t.Fatal(err)
				}
			}
			must(t, stop())
			must(t, conn.SetReadDeadline(time.Now().Add(time.Second)))
			if _, _, err := conn.ReadMessage(); err == nil || os.IsTimeout(err) {
				t.Fatalf("停服未关闭连接: %v", err)
			}
		})
	}
}
