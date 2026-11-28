package distributor

import (
	"fmt"
	"io"
	"os"
)

// TextLogger 把每条迁移写成一行人类可读文本。
// 输出内容只包含集群名、增减数量与原因；调用方传入的凭据不会经过这里。
type TextLogger struct {
	w io.Writer
}

// NewTextLogger 创建写入 w 的文本日志；w 为 nil 时写到标准错误。
func NewTextLogger(w io.Writer) TextLogger {
	if w == nil {
		w = os.Stderr
	}
	return TextLogger{w: w}
}

// Log 实现 Logger 接口。写入失败时静默忽略，避免日志故障影响分配。
func (l TextLogger) Log(m Migration) {
	verb := "新增副本"
	if m.Delta < 0 {
		verb = "删除副本"
	}
	fmt.Fprintf(l.w, "迁移: 集群=%s %s=%d 原因=%s\n",
		m.Cluster, verb, absInt(m.Delta), m.Reason)
}

func absInt(n int) int {
	if n < 0 {
		return -n
	}
	return n
}

// CaptureLogger 把迁移条目收集在内存中，主要供测试使用。
type CaptureLogger struct {
	Entries []Migration
}

// Log 实现 Logger 接口。
func (c *CaptureLogger) Log(m Migration) {
	c.Entries = append(c.Entries, m)
}
