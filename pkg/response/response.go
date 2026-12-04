// Package response 为 Gin 处理器提供统一的 JSON 响应辅助函数。
//
// 设计决策：
//   - 使用 Go 泛型来生成类型安全的 API 响应包裹体，避免每次调用都做类型断言。
//   - 所有 API 接口统一使用 { "code": 0, "message": "success", "data": T } 格式，
//     其中 code == 0 表示成功，非 0 表示错误。
//   - Error() 函数会从业务错误码自动推导合适的 HTTP 状态码，
//     避免每个 handler 都写一次状态码映射逻辑。
//
// 响应码与 HTTP 状态码的映射规则：
//
//	0       → 200 OK
//	4xx     → 对应的 4xx 状态码
//	5xxxx   → 500 Internal Server Error（业务层 5 位错误码，从 50000 开始）
//	5xx     → 500 Internal Server Error（通用服务端错误）
package response

import (
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/zhiguang/app/pkg/errcode"
)

const (
	ResponseMessageSuccess = "success"
	ResponseMessageCreated = "created"
)

// APIResponse 是所有 API 接口统一使用的 JSON 响应结构。
// 当 Code == 0 时表示请求成功；非 0 则表示发生错误。
type APIResponse[T any] struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    T      `json:"data,omitempty"`
}

// Success 写入 HTTP 200 OK 响应，响应码固定为 0，并携带业务数据。
func Success[T any](c *gin.Context, data T) {
	c.JSON(http.StatusOK, APIResponse[T]{
		Code:    0,
		Message: ResponseMessageSuccess,
		Data:    data,
	})
}

// Created 写入 HTTP 201 Created 响应，用于资源创建成功后的响应。
func Created[T any](c *gin.Context, data T) {
	c.JSON(http.StatusCreated, APIResponse[T]{
		Code:    0,
		Message: ResponseMessageCreated,
		Data:    data,
	})
}

// NoContent 写入 HTTP 204 No Content 响应，不返回响应体。
func NoContent(c *gin.Context) {
	c.Status(http.StatusNoContent)
}

// Error 根据 AppError 中的业务错误码自动推导合适的 HTTP 状态码并返回错误响应。
func Error(c *gin.Context, appErr *errcode.AppError) {
	httpStatus := errcode.HTTPStatusFromCode(appErr.Code)
	c.AbortWithStatusJSON(httpStatus, APIResponse[any]{
		Code:    int(appErr.Code),
		Message: appErr.Message,
	})
}

// Fail 使用显式指定的 HTTP 状态码和错误消息返回失败响应。
func Fail(c *gin.Context, httpStatus int, msg string) {
	c.AbortWithStatusJSON(httpStatus, APIResponse[any]{
		Code:    httpStatus,
		Message: msg,
	})
}

// Abort 使用 AppError 直接中止请求，不包裹 APIResponse 结构。
func Abort(c *gin.Context, appErr *errcode.AppError) {
	c.AbortWithStatusJSON(errcode.HTTPStatusFromCode(appErr.Code), appErr)
}
