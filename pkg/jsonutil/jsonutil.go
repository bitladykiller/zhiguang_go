// Package jsonutil 提供 JSON 相关的通用工具函数。
package jsonutil

import "encoding/json"

// ParseStringArray 将 JSON 字符串数组反序列化为 Go []string。
func ParseStringArray(raw *string) []string {
	if raw == nil {
		return []string{}
	}
	var arr []string
	if err := json.Unmarshal([]byte(*raw), &arr); err != nil {
		return []string{}
	}
	return arr
}

// StrPtr 将非空字符串转为 *string 指针，空字符串返回 nil。
func StrPtr(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}
