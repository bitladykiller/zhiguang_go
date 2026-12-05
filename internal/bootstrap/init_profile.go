package bootstrap

import (
	"gorm.io/gorm"

	"github.com/zhiguang/app/internal/profile"
)

// initProfile 装配用户资料处理器。
func initProfile(db *gorm.DB) *profile.ProfileHandler {
	profileRepo := profile.NewProfileRepository(db)
	profileSvc := profile.NewProfileService(profileRepo)
	return profile.NewProfileHandler(profileSvc)
}
