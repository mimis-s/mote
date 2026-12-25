// uid 包为同一进程的所有服务生成正 int64 业务编号。
package uid

import (
	"errors"
	"strconv"
	"time"
)

// 编码一旦写入存档，就不能单独修改任一节点的纪元、精度或位宽。
const (
	EpochMillis  int64 = 1767225600000 // 2026-01-01 00:00:00 UTC。
	Tick               = 4 * time.Millisecond
	machineBits        = 12
	sequenceBits       = 12
	timeShift          = machineBits + sequenceBits
	MaxMachineID       = 1<<machineBits - 1
	maxSequence        = 1<<sequenceBits - 1
	TickLimit          = 1 << (63 - timeShift) // 有效时间刻度的上界，不含该值。
)

var (
	ErrNotReady = errors.New("uid: generator not running")
	ErrLease    = errors.New("uid: invalid or expired machine lease")
	ErrWindow   = errors.New("uid: timestamp outside authorized window")
	ErrTime     = errors.New("uid: timestamp outside representable range")
)

// ID 从高到低依次为符号位、39 位时间、12 位机器编号、12 位序列。零值保留。
type ID int64

// Timestamp 返回发号刻度起点的 UTC 时间，精度为 4 毫秒。
func (id ID) Timestamp() time.Time {
	return time.UnixMilli(EpochMillis + (int64(id)>>timeShift)*Tick.Milliseconds()).UTC()
}

// MachineID 返回发号进程使用的机器编号，不能用于定位当前业务归属。
func (id ID) MachineID() uint16 { return uint16(id >> sequenceBits & MaxMachineID) }

// Sequence 返回当前机器在该时间刻度内的序列号。
func (id ID) Sequence() uint16 { return uint16(id & maxSequence) }

// String 返回完整的十进制编号，供日志和浏览器协议使用。
func (id ID) String() string { return strconv.FormatInt(int64(id), 10) }

// New 使用当前节点的发号器。没有通过启动校验时不会回退到机器编号 0。
func New() (ID, error) { return process.next(nil) }
