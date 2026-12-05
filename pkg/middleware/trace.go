// Package middleware 提供一组 Gin 中间件组件。
package middleware

import (
	"context"
	"time"

	"github.com/zhiguang/app/pkg/contextutil"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

// TraceIDHeader 是向下游服务传递 trace id 的 HTTP 头名称。
const TraceIDHeader = "X-Trace-ID"

// contextKeyTraceID 是 Gin 上下文中存储 trace id 的键。
const contextKeyTraceID = "trace_id"

// TraceMiddleware 沿用或生成请求追踪 ID，并写入响应头和请求上下文。
// timeout 为正数时为请求上下文加截止时间。
func TraceMiddleware(timeout time.Duration) gin.HandlerFunc {
	return func(c *gin.Context) {
		// 提取或生成 trace id
		traceID := c.GetHeader(TraceIDHeader)
		if traceID == "" {
			traceID = uuid.New().String()
		}

		// 存入 Gin 上下文
		c.Set(contextKeyTraceID, traceID)
		// 同步注入 request context：服务层与审计通过 contextutil.TraceIDFrom 读取。
		c.Request = c.Request.WithContext(contextutil.WithTraceID(c.Request.Context(), traceID))

		// 返回给客户端
		c.Header(TraceIDHeader, traceID)

		// 设置请求超时
		if timeout > 0 {
			ctx, cancel := context.WithTimeout(c.Request.Context(), timeout)
			defer cancel()
			c.Request = c.Request.WithContext(ctx)
		}

		c.Next()
	}
}

// GetTraceID 从 Gin 上下文中提取 trace id。
//
// 参数：
//   - c: Gin 上下文
//
// 返回值：
//   - string: trace id（如果 TraceMiddleware 未启用则返回空字符串）
func GetTraceID(c *gin.Context) string {
	val, exists := c.Get(contextKeyTraceID)
	if !exists {
		return ""
	}
	traceID, ok := val.(string)
	if !ok {
		return ""
	}
	return traceID
}
