package logger

import (
	"compress/gzip"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// 维护请求只表示需要扫描，队列满时已有请求会处理最新状态。
func (w *fileWriter) notify() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

func (w *fileWriter) maintain() {
	defer close(w.done)
	ticker := time.NewTicker(time.Hour)
	defer ticker.Stop()
	for {
		select {
		case _, ok := <-w.wake:
			if !ok {
				return
			}
		case <-ticker.C:
		}
		w.scan(time.Now())
	}
}

type archiveFile struct {
	path string      // 已排除活动日志的候选文件。
	info os.FileInfo // 扫描时的文件信息，删除前检查文件是否已被替换。
}

func (w *fileWriter) scan(now time.Time) {
	w.mu.Lock()
	p, active := w.policy, w.active
	w.mu.Unlock()
	if p == nil {
		return
	}

	entries, err := os.ReadDir(p.dir)
	if err != nil {
		w.report(err)
		return
	}
	var history []archiveFile
	for _, entry := range entries {
		if !entry.Type().IsRegular() || !p.match.MatchString(entry.Name()) {
			continue
		}
		path := filepath.Join(p.dir, entry.Name())
		if path == active {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			if !os.IsNotExist(err) {
				w.report(err)
			}
			continue
		}
		if info.Mode().IsRegular() {
			history = append(history, archiveFile{path, info})
		}
	}
	// ReadDir 已按文件名排序，时间相同时保留序号更大的备份。
	sort.SliceStable(history, func(i, j int) bool {
		return history[i].info.ModTime().Before(history[j].info.ModTime())
	})
	cutoff := now.Add(-p.age)
	for i, item := range history {
		remove := item.info.ModTime().Before(cutoff) || p.backups > 0 && len(history)-i > p.backups
		if !remove && (!p.compress || strings.HasSuffix(item.path, ".gz")) {
			continue
		}
		w.mu.Lock()
		stale := w.policy != p || w.active != active
		w.mu.Unlock()
		if stale {
			return
		}
		if err := w.archive(p, active, item, remove); err != nil {
			w.report(fmt.Errorf("archive %s: %w", item.path, err))
		}
	}
}

// 压缩与校验不持锁。提交前检查热更、跨日切换以及源文件变化。
func (w *fileWriter) archive(p *filePolicy, active string, item archiveFile, remove bool) error {
	var temp string
	if !remove {
		var err error
		temp, err = gzipTemp(item)
		if err != nil {
			return err
		}
		defer os.Remove(temp)
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	if w.policy != p || w.active != active || item.path == w.active {
		return nil
	}
	info, err := os.Lstat(item.path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !os.SameFile(info, item.info) || info.Size() != item.info.Size() || !info.ModTime().Equal(item.info.ModTime()) {
		return nil
	}
	if !remove {
		dst := item.path + ".gz"
		if _, err := os.Lstat(dst); err == nil {
			return fmt.Errorf("archive already exists: %s", dst)
		} else if !os.IsNotExist(err) {
			return err
		}
		if err := os.Rename(temp, dst); err != nil {
			return err
		}
	}
	return os.Remove(item.path)
}

// 在原目录写入临时文件，回读到末尾以验证 gzip 校验和，成功后才允许替换原文件。
func gzipTemp(item archiveFile) (string, error) {
	src, err := os.Open(item.path)
	if err != nil {
		return "", err
	}
	defer src.Close()
	tmp, err := os.CreateTemp(filepath.Dir(item.path), ".mote-*.tmp")
	if err != nil {
		return "", err
	}
	name := tmp.Name()
	ok := false
	defer func() {
		if !ok {
			_ = tmp.Close()
			_ = os.Remove(name)
		}
	}()

	zip := gzip.NewWriter(tmp)
	zip.ModTime = item.info.ModTime()
	if _, err := io.Copy(zip, src); err != nil {
		return "", err
	}
	if err := zip.Close(); err != nil {
		return "", err
	}
	if err := tmp.Sync(); err != nil {
		return "", err
	}
	if _, err := tmp.Seek(0, io.SeekStart); err != nil {
		return "", err
	}
	reader, err := gzip.NewReader(tmp)
	if err != nil {
		return "", err
	}
	n, err := io.Copy(io.Discard, reader)
	if err != nil {
		return "", err
	}
	if err := reader.Close(); err != nil {
		return "", err
	}
	if n != item.info.Size() {
		return "", io.ErrUnexpectedEOF
	}
	if err := tmp.Close(); err != nil {
		return "", err
	}
	if err := os.Chtimes(name, item.info.ModTime(), item.info.ModTime()); err != nil {
		return "", err
	}
	ok = true
	return name, nil
}
