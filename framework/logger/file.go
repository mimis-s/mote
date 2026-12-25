package logger

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

// FileConfig 控制原有输出之外的文件副本。所有字段均支持热更新。
type FileConfig struct {
	Path       string `yaml:"path"`        // 文件路径，文件名支持时间占位符；空路径关闭文件输出。
	MaxSize    string `yaml:"max_size"`    // 单个文件的轮转阈值，默认 100MB，纯数字按 MiB 解析。
	MaxAge     string `yaml:"max_age"`     // 历史日志保留时间，默认 7d，纯数字按天解析。
	MaxBackups int    `yaml:"max_backups"` // 最多保留的历史文件数，0 表示只按时间清理。
	Compress   bool   `yaml:"compress"`    // 启用后后台压缩历史文件。
}

type filePolicy struct {
	dir      string         // 绝对目录，不递归扫描子目录。
	name     string         // 当前目录内的文件名模板。
	match    *regexp.Regexp // 只匹配该模板对应的历史日志和编号备份。
	limit    int64          // 按字节计算的轮转阈值。
	age      time.Duration  // 按最后修改时间计算的保留时长。
	backups  int            // 历史文件数量上限。
	compress bool           // 是否压缩尚未压缩的历史文件。
}

var timeToken = regexp.MustCompile(`\{(yyyy|yy|MM|dd|HH|mm)\}`)
var timeLayouts = map[string]string{
	"{yyyy}": "2006", "{yy}": "06", "{MM}": "01",
	"{dd}": "02", "{HH}": "15", "{mm}": "04",
}

func parseFileSize(raw string) (int64, error) {
	s := strings.ToUpper(strings.TrimSpace(raw))
	if s == "" || s == "0" {
		return 100 << 20, nil
	}
	unit := int64(1 << 20)
	switch {
	case strings.HasSuffix(s, "KB"):
		unit, s = 1<<10, strings.TrimSuffix(s, "KB")
	case strings.HasSuffix(s, "MB"):
		s = strings.TrimSuffix(s, "MB")
	case strings.HasSuffix(s, "GB"):
		unit, s = 1<<30, strings.TrimSuffix(s, "GB")
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n <= 0 || n > math.MaxInt64/unit {
		return 0, fmt.Errorf("logger: invalid file.max_size %q", raw)
	}
	return n * unit, nil
}

func parseFileAge(raw string) (time.Duration, error) {
	s := strings.TrimSpace(raw)
	if s == "" || s == "0" {
		return 7 * 24 * time.Hour, nil
	}
	if days, err := strconv.ParseInt(strings.TrimSuffix(s, "d"), 10, 64); err == nil {
		const day = 24 * time.Hour
		if days > 0 && days <= math.MaxInt64/int64(day) {
			return time.Duration(days) * day, nil
		}
	} else if age, err := time.ParseDuration(s); err == nil && age > 0 {
		return age, nil
	}
	return 0, fmt.Errorf("logger: invalid file.max_age %q", raw)
}

func (c FileConfig) policy() (*filePolicy, error) {
	limit, err := parseFileSize(c.MaxSize)
	if err != nil {
		return nil, err
	}
	age, err := parseFileAge(c.MaxAge)
	if err != nil {
		return nil, err
	}
	if c.MaxBackups < 0 {
		return nil, errors.New("logger: file.max_backups must not be negative")
	}
	if c.Path == "" {
		return nil, nil
	}
	path, err := filepath.Abs(c.Path)
	if err != nil {
		return nil, err
	}
	dir, name := filepath.Dir(path), filepath.Base(path)
	stem, ok := strings.CutSuffix(name, ".log")
	if !ok || stem == "" || strings.ContainsAny(dir, "{}\x00") ||
		strings.ContainsAny(timeToken.ReplaceAllString(stem, ""), "{}*?\x00") {
		return nil, fmt.Errorf("logger: invalid file.path %q", c.Path)
	}
	// 按字面匹配静态部分，避免将其他服务的日志或临时文件纳入清理范围。
	var pattern strings.Builder
	pattern.WriteByte('^')
	pos := 0
	for _, part := range timeToken.FindAllStringIndex(stem, -1) {
		pattern.WriteString(regexp.QuoteMeta(stem[pos:part[0]]))
		if stem[part[0]:part[1]] == "{yyyy}" {
			pattern.WriteString("[0-9]{4}")
		} else {
			pattern.WriteString("[0-9]{2}")
		}
		pos = part[1]
	}
	pattern.WriteString(regexp.QuoteMeta(stem[pos:]))
	pattern.WriteString(`(_[0-9]{4,})`)
	if pos != 0 {
		// 时间模板会产生无编号的跨期日志；固定路径只管理带序号的备份。
		pattern.WriteByte('?')
	}
	pattern.WriteString(`\.log(\.gz)?$`)
	match, err := regexp.Compile(pattern.String())
	if err != nil {
		return nil, err
	}
	return &filePolicy{dir: dir, name: name, match: match, limit: limit, age: age, backups: c.MaxBackups, compress: c.Compress}, nil
}

func (p *filePolicy) path(now time.Time) string {
	name := timeToken.ReplaceAllStringFunc(p.name, func(token string) string {
		return now.Format(timeLayouts[token])
	})
	return filepath.Join(p.dir, name)
}

// 写入状态只有一个写入者。维护协程只读取策略和活动路径，不接触文件句柄。
type fileWriter struct {
	file   *os.File // 仅关闭自身打开的文件。
	size   int64    // 当前文件的已写字节数，重启时从已有文件恢复。
	minute int64    // 上次解析路径的分钟编号。
	index  int      // 当前活动路径下最近使用的轮转序号。

	mu     sync.Mutex    // 保护活动路径切换与后台删除、归档提交，压缩期间不持锁。
	policy *filePolicy   // 已生效的只读策略，关闭文件输出时为 nil。
	active string        // 后台维护必须排除的当前文件。
	wake   chan struct{} // 容量为一，合并密集轮转产生的维护请求。
	done   chan struct{} // 后台维护结束信号。
	report func(error)   // 向 Logger 报告文件错误，不递归写日志。
}

func (w *fileWriter) configure(c FileConfig, now time.Time) error {
	p, err := c.policy()
	if err != nil {
		return err
	}
	if p != nil {
		if err = os.MkdirAll(p.dir, 0755); err != nil {
			return err
		}
	}
	return w.switchFile(p, now)
}

// 先打开新文件再切换；目标不可用时保留旧文件和旧策略。
func (w *fileWriter) switchFile(p *filePolicy, now time.Time) error {
	var path string
	if p != nil {
		path = p.path(now)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if path != w.active || (p != nil && w.file == nil) {
		var next *os.File
		var size int64
		if path != "" {
			// 打开前先排除符号链接和命名管道，避免写入意外目标或卡在打开操作上。
			if info, err := os.Lstat(path); err == nil {
				if !info.Mode().IsRegular() {
					return fmt.Errorf("logger: not a regular file: %s", path)
				}
			} else if !os.IsNotExist(err) {
				return err
			}
			f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
			if err != nil {
				return err
			}
			info, err := f.Stat()
			if err != nil || !info.Mode().IsRegular() {
				_ = f.Close()
				if err != nil {
					return err
				}
				return fmt.Errorf("logger: not a regular file: %s", path)
			}
			next, size = f, info.Size()
		}
		if w.file != nil {
			if err := w.file.Close(); err != nil {
				w.report(err)
			}
		}
		if path != w.active {
			w.index = 0
		}
		w.file, w.size, w.active = next, size, path
	}
	w.policy, w.minute = p, now.Unix()/60
	if p != nil {
		if w.wake == nil {
			w.wake, w.done = make(chan struct{}, 1), make(chan struct{})
			go w.maintain()
		}
		w.notify()
	}
	return nil
}

func (w *fileWriter) rotate(now time.Time) error {
	// 同一文件族由单个 Logger 独占，重启后跳过已有的普通和压缩备份。
	var backup string
	for {
		w.index++
		backup = fmt.Sprintf("%s_%04d.log", strings.TrimSuffix(w.active, ".log"), w.index)
		if _, err := os.Lstat(backup); err == nil {
			continue
		} else if !os.IsNotExist(err) {
			return err
		}
		if _, err := os.Lstat(backup + ".gz"); err == nil {
			continue
		} else if !os.IsNotExist(err) {
			return err
		}
		break
	}
	err := w.file.Close()
	w.file = nil
	if err != nil {
		return err
	}
	if err = os.Rename(w.active, backup); err != nil {
		return err
	}
	return w.switchFile(w.policy, now)
}

// 只在跨分钟时重新展开路径。批次跨越阈值时按换行切分，单条超大日志完整写入。
func (w *fileWriter) write(data []byte, now time.Time) error {
	if w.file == nil || now.Unix()/60 != w.minute {
		if w.file == nil || w.policy.path(now) != w.active {
			if err := w.switchFile(w.policy, now); err != nil {
				return err
			}
		}
		w.minute = now.Unix() / 60
	}
	for len(data) > 0 {
		n := len(data)
		left := w.policy.limit - w.size
		if int64(n) > left {
			n = bytes.LastIndexByte(data[:max(0, left)], '\n') + 1
			if n == 0 {
				if w.size > 0 {
					if err := w.rotate(now); err != nil {
						return err
					}
					continue
				}
				n = bytes.IndexByte(data, '\n') + 1
				if n == 0 {
					n = len(data)
				}
			}
		}
		written, err := writeFull(w.file, data[:n])
		w.size += int64(written)
		if err != nil {
			return err
		}
		data = data[n:]
	}
	return nil
}

func (w *fileWriter) close() {
	if w.file != nil {
		if err := w.file.Close(); err != nil {
			w.report(err)
		}
	}
	if w.wake != nil {
		close(w.wake)
		<-w.done
	}
}
