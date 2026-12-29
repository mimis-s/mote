// Package testkit 为集成测试提供独立的本地依赖。
package testkit

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// NATS 只绑定本机随机端口，独立存储目录不会接触开发环境的 NATS。
func NATS(t *testing.T) string {
	t.Helper()
	exe, err := exec.LookPath("nats-server")
	if err != nil {
		t.Skip("集成测试需要 nats-server")
	}
	dir := t.TempDir()
	cmd := exec.Command(exe, "-js", "-a", "127.0.0.1", "-p", "-1", "-sd", dir, "--ports_file_dir", dir)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		files, _ := filepath.Glob(filepath.Join(dir, "*.ports"))
		if len(files) == 0 {
			continue
		}
		data, _ := os.ReadFile(files[0])
		var ports struct {
			Nats []string `json:"nats"` // 由 NATS 服务端分配的地址。
		}
		if json.Unmarshal(data, &ports) == nil && len(ports.Nats) > 0 {
			return ports.Nats[0]
		}
	}
	t.Fatal("等待 NATS 端口超时")
	return ""
}
