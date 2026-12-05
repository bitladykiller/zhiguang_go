// Package model 存放跨模块共享的领域模型（用户、扩散事件等纯数据结构，不含行为）。
package model

import "time"

// User 映射到 users 表，是 auth 和 profile 两模块共享的用户模型。
type User struct {
	ID           uint64     `gorm:"column:id" json:"id"`
	ZgID         *string    `gorm:"column:zg_id" json:"zg_id,omitempty"`
	Phone        *string    `gorm:"column:phone" json:"phone,omitempty"`
	Email        *string    `gorm:"column:email" json:"email,omitempty"`
	PasswordHash *string    `gorm:"column:password_hash" json:"-"`
	Nickname     string     `gorm:"column:nickname" json:"nickname"`
	Avatar       *string    `gorm:"column:avatar" json:"avatar,omitempty"`
	TagsJSON     *string    `gorm:"column:tags_json" json:"tags_json,omitempty"`
	Birthday     *time.Time `gorm:"column:birthday" json:"birthday,omitempty"`
	Gender       *string    `gorm:"column:gender" json:"gender,omitempty"`
	Bio          *string    `gorm:"column:bio" json:"bio,omitempty"`
	School       *string    `gorm:"column:school" json:"school,omitempty"`
	CreatedAt    time.Time  `gorm:"column:created_at" json:"created_at"`
	UpdatedAt    time.Time  `gorm:"column:updated_at" json:"updated_at"`
}
