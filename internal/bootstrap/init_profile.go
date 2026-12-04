package bootstrap

import (
	"github.com/jmoiron/sqlx"

	"github.com/zhiguang/app/internal/profile"
)

// initProfile 创建资料模块的完整服务栈。
func initProfile(db *sqlx.DB) *profile.ProfileHandler {
	profileRepo := profile.NewProfileRepository(db)
	profileSvc := profile.NewProfileService(profileRepo)
	return profile.NewProfileHandler(profileSvc)
}
