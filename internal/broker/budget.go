package broker

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
)

// MemoryBudget 用来统计当前队列实际占掉的内存。
// 所有订阅共用这一份额度。
type MemoryBudget struct {
	used  atomic.Int64
	limit int64
}

func NewMemoryBudget(limit int64) *MemoryBudget {
	return &MemoryBudget{limit: limit}
}

// TryAcquire 尝试申请一段内存，超出上限就返回 false。
func (mb *MemoryBudget) TryAcquire(n int64) bool {
	for {
		cur := mb.used.Load()
		if cur+n > mb.limit {
			return false
		}
		if mb.used.CompareAndSwap(cur, cur+n) {
			return true
		}
	}
}

// ForceAcquire 直接记账，不看上限。
// 一些必须留在内存里的消息会走这里。
func (mb *MemoryBudget) ForceAcquire(n int64) {
	mb.used.Add(n)
}

// Release 释放一段已占用的内存额度。
func (mb *MemoryBudget) Release(n int64) {
	if mb.used.Add(-n) < 0 {
		mb.used.Store(0)
	}
}

func (mb *MemoryBudget) Used() int64  { return mb.used.Load() }
func (mb *MemoryBudget) Limit() int64 { return mb.limit }

// ─── System memory detection ────────────────────────────────────────────────

// DetectSystemMemory 从 /proc/meminfo 里读出机器总内存。
// 读不到就返回 0。
func DetectSystemMemory() int64 {
	f, err := os.Open("/proc/meminfo")
	if err != nil {
		return 0
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "MemTotal:") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) >= 2 {
			kb, err := strconv.ParseInt(fields[1], 10, 64)
			if err == nil {
				return kb * 1024
			}
		}
	}
	return 0
}

// FormatBytes 把字节数转成便于阅读的字符串。
func FormatBytes(b int64) string {
	const (
		KB = 1024
		MB = KB * 1024
		GB = MB * 1024
	)
	switch {
	case b >= GB:
		return fmt.Sprintf("%.1fGB", float64(b)/float64(GB))
	case b >= MB:
		return fmt.Sprintf("%.1fMB", float64(b)/float64(MB))
	case b >= KB:
		return fmt.Sprintf("%.1fKB", float64(b)/float64(KB))
	default:
		return fmt.Sprintf("%dB", b)
	}
}
