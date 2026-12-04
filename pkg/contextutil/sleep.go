// Package contextutil 提供 context 相关的通用工具函数。
package contextutil

import (
	"context"
	"time"
)

// Sleep 在 ctx 可取消的前提下等待 d 时长。
func Sleep(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
