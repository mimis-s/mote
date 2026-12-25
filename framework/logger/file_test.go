package logger

import (
	"bytes"
	"compress/gzip"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func readLog(t *testing.T, path string) string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var r io.Reader = f
	if strings.HasSuffix(path, ".gz") {
		z, err := gzip.NewReader(f)
		if err != nil {
			t.Fatal(err)
		}
		defer z.Close()
		r = z
	}
	data, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func TestFileRotateBySizeAndDate(t *testing.T) {
	dir := t.TempDir()
	w := &fileWriter{report: func(err error) { t.Error(err) }}
	at := time.Date(2026, 1, 3, 23, 59, 59, 0, time.UTC)
	cfg := FileConfig{Path: filepath.Join(dir, "game_{yyyy}-{MM}-{dd}.log"), MaxSize: "1KB", Compress: true}
	base := filepath.Join(dir, "game_2026-01-03")
	if err := os.WriteFile(base+"_0001.log.gz", []byte("旧备份"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := w.configure(cfg, at); err != nil {
		t.Fatal(err)
	}
	a, b := strings.Repeat("a", 700)+"\n", strings.Repeat("b", 500)+"\n"
	large := strings.Repeat("x", 1500) + "\n"
	if err := w.write([]byte(a+b+large+"last\n"), at); err != nil {
		t.Error(err)
	}
	if err := w.write([]byte("next\n"), at.Add(time.Second)); err != nil {
		t.Error(err)
	}
	w.close()
	if got, err := os.ReadFile(base + "_0001.log.gz"); err != nil || string(got) != "旧备份" {
		t.Fatalf("已有备份被覆盖 %v", err)
	}
	for name, want := range map[string]string{
		"game_2026-01-03_0002.log.gz": a,
		"game_2026-01-03_0003.log.gz": b,
		"game_2026-01-03_0004.log.gz": large,
		"game_2026-01-03.log.gz":      "last\n",
		"game_2026-01-04.log":         "next\n",
	} {
		if got := readLog(t, filepath.Join(dir, name)); got != want {
			t.Fatalf("文件 %s 内容不符，读取到 %d 字节", name, len(got))
		}
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 6 {
		t.Fatalf("存在额外文件 %v %v", entries, err)
	}
}

func TestFileDefaultRetentionAndBackupCount(t *testing.T) {
	dir := t.TempDir()
	now := time.Now().Truncate(time.Second)
	const day = 24 * time.Hour
	for name, age := range map[string]time.Duration{
		"game_0001.log": 8 * day, "game_0002.log.gz": 9 * day, "game_0003.log": 6 * day,
		"game_0004.log": day, "other_0001.log": 12 * day, "game_notes.log": 12 * day,
		"game_0001.log.extra": 10 * day, "game.log": 9 * day,
	} {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(name), 0600); err != nil {
			t.Fatal(err)
		}
		stamp := now.Add(-age)
		if err := os.Chtimes(path, stamp, stamp); err != nil {
			t.Fatal(err)
		}
	}
	cfg := FileConfig{Path: filepath.Join(dir, "game.log"), Compress: true}
	w := &fileWriter{report: func(err error) { t.Error(err) }}
	if err := w.configure(cfg, now); err != nil {
		t.Fatal(err)
	}
	w.close()
	for _, name := range []string{"game_0001.log", "game_0002.log.gz", "game_0003.log", "game_0004.log"} {
		if _, err := os.Stat(filepath.Join(dir, name)); !os.IsNotExist(err) {
			t.Fatalf("备份应过期或已转为压缩文件 %s: %v", name, err)
		}
	}
	for _, name := range []string{"game.log", "game_notes.log", "game_0001.log.extra", "other_0001.log"} {
		if got := readLog(t, filepath.Join(dir, name)); got != name {
			t.Errorf("不应修改 %s", name)
		}
	}
	old := filepath.Join(dir, "game_0003.log.gz")
	if got := readLog(t, old); got != "game_0003.log" {
		t.Fatalf("压缩内容有误 %q", got)
	}
	if info, err := os.Stat(old); err != nil || !info.ModTime().Equal(now.Add(-6*day)) {
		t.Fatalf("修改时间未保留 %v", err)
	}
	// 直接推进维护时钟，验证空闲期间无需新写入也会清理过期备份。
	w.scan(now.Add(2 * day))
	if _, err := os.Stat(old); !os.IsNotExist(err) {
		t.Fatalf("过期压缩包未删除 %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "game_0005.log"), []byte("新"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg.MaxBackups = 1
	w = &fileWriter{report: func(err error) { t.Error(err) }}
	if err := w.configure(cfg, now); err != nil {
		t.Fatal(err)
	}
	w.close()
	if _, err := os.Stat(filepath.Join(dir, "game_0004.log.gz")); !os.IsNotExist(err) {
		t.Fatal("超过备份数量后应删除最旧文件")
	}
	if got := readLog(t, filepath.Join(dir, "game_0005.log.gz")); got != "新" {
		t.Fatal("应保留最新的备份")
	}
}

func TestFileCompressionConflictPreservesSource(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "app_0001.log")
	for _, name := range []string{path, path + ".gz"} {
		if err := os.WriteFile(name, []byte(name), 0600); err != nil {
			t.Fatal(err)
		}
	}
	var failure error
	w := &fileWriter{report: func(err error) { failure = err }}
	if err := w.configure(FileConfig{Path: filepath.Join(dir, "app.log"), Compress: true}, time.Now()); err != nil {
		t.Fatal(err)
	}
	w.close()
	if failure == nil {
		t.Fatal("压缩目标冲突应报告错误")
	}
	for _, name := range []string{path, path + ".gz"} {
		if data, err := os.ReadFile(name); err != nil || string(data) != name {
			t.Fatal("压缩失败不应覆盖源文件或已有压缩包")
		}
	}
}

func TestFileMirrorStripsTerminalColors(t *testing.T) {
	var console bytes.Buffer
	o := &output{writer: &console, done: make(chan struct{})}
	path := filepath.Join(t.TempDir(), "node.log")
	if err := o.configureFile(FileConfig{Path: path}); err != nil {
		t.Fatal(err)
	}
	p := []byte("\x1b[32m玩家登录\x1b[0m\n\x1b[31m失败\x1b[0m\n")
	_, err := o.write(p, 2)
	o.finish()
	if err != nil || !bytes.Equal(console.Bytes(), p) || readLog(t, path) != "玩家登录\n失败\n" {
		t.Fatal("终端与文件颜色处理有误")
	}
}
