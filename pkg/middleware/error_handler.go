// Package middleware 提供一组 Gin 中间件组件。
package middleware

import (
	"github.com/gin-gonic/gin"
	"go.uber.org/zap"

	"github.com/zhiguang/app/pkg/errcode"
)

// ErrorLogMiddleware 记录 handler 中通过 c.Error(err) 报告的错误。
func ErrorLogMiddleware(logger *zap.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Next()

		// 从 Gin 的错误列表中提取并记录
		errs := c.Errors
		if len(errs) == 0 {
			return
		}

		for _, e := range errs {
			if e.Err != nil {
				logger.Error("handler error",
					zap.Error(e.Err),
				)
			}
		}
	}
}

// RecordError 将原始 error 存入 Gin 上下文，供 ErrorLogMiddleware 记录。
func RecordError(c *gin.Context, err error) {
	if err != nil {
		_ = c.Error(err)
	}
}

// ToAppErr 将任意 error 转换为 *errcode.AppError。
func ToAppErr(err error) *errcode.AppError {
	if err == nil {
		return errcode.ErrInternal.WithMsg("nil error")
	}
	if appErr, ok := err.(*errcode.AppError); ok {
		return appErr
	}
	return errcode.ErrInternal.WithMsg("internal error")
}
