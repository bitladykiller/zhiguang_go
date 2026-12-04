package contextutil

import "context"

// traceIDKey 是 request context 中 trace id 的私有类型键（避免字符串键碰撞）。
type traceIDKey struct{}

// WithTraceID 把 trace id 注入 context。
func WithTraceID(ctx context.Context, traceID string) context.Context {
	return context.WithValue(ctx, traceIDKey{}, traceID)
}

// TraceIDFrom 取出 trace id；不存在时返回空串。
func TraceIDFrom(ctx context.Context) string {
	if v, ok := ctx.Value(traceIDKey{}).(string); ok {
		return v
	}
	return ""
}
