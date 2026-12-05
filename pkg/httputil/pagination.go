package httputil

import (
	"github.com/gin-gonic/gin"
)

// Pagination 封装通用的分页查询参数。
type Pagination struct {
	Page int // 页码，从 1 开始
	Size int // 每页数量
}

// ParsePagination 读取页码和页大小，并将非正页码修正为 1。
func ParsePagination(c *gin.Context, pageKey, sizeKey string, defaultPage, defaultSize int) Pagination {
	page := QueryInt(c, pageKey, defaultPage)
	size := QueryInt(c, sizeKey, defaultSize)
	if page <= 0 {
		page = 1
	}
	if size <= 0 {
		size = defaultSize
	}
	return Pagination{Page: page, Size: size}
}

// LimitOffset 封装 offset 风格的分页参数。
type LimitOffset struct {
	Limit  int // 返回数量
	Offset int // 偏移量
}

// ParseLimitOffset 读取数量和偏移量，并归一化越界值。
func ParseLimitOffset(c *gin.Context, limitKey, offsetKey string, defaultLimit, defaultOffset int) LimitOffset {
	limit := QueryInt(c, limitKey, defaultLimit)
	offset := QueryInt(c, offsetKey, defaultOffset)
	if limit <= 0 {
		limit = defaultLimit
	}
	if offset < 0 {
		offset = 0
	}
	return LimitOffset{Limit: limit, Offset: offset}
}
