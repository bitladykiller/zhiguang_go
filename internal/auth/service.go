package auth

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode"

	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
	"golang.org/x/crypto/bcrypt"

	"github.com/zhiguang/app/pkg/config"
	"github.com/zhiguang/app/pkg/errcode"
	"github.com/zhiguang/app/pkg/redislock"
)

// tokenKindRefresh 是刷新令牌在 JWT claims 中的类型标识（与 jwt.go 签发处一致）。
const tokenKindRefresh = "refresh"

var (
	phoneRegex = regexp.MustCompile(`^1[3-9]\d{9}$`)
	emailRegex = regexp.MustCompile(`^[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}$`)
)

// AuthService 编排整个鉴权域的业务流程：
// 包括发送验证码、注册、登录、刷新令牌、登出、重置密码、读取当前用户信息。
//
// 设计模式：
//   - Facade：对 JwtService、VerificationService、仓储等依赖提供统一业务入口
//   - Strategy：同一个登录接口同时支持密码登录和验证码登录两种策略
type AuthService struct {
	repo                 *AuthRepository
	verifSvc             *VerificationService
	jwtSvc               *JwtService
	tokenStore           RefreshTokenStore
	redis                *redis.Client
	cfg                  *config.AuthConfig
	refreshLockOptions   redislock.Options
	refreshLockRetryWait time.Duration
	refreshLockTimeout   time.Duration
	logger               *zap.Logger
}

// NewAuthService 使用完整依赖创建 AuthService。
func NewAuthService(
	repo *AuthRepository,
	verifSvc *VerificationService,
	jwtSvc *JwtService,
	tokenStore RefreshTokenStore,
	redisClient *redis.Client,
	cfg *config.AuthConfig,
	logger *zap.Logger,
) *AuthService {
	if logger == nil {
		logger = zap.L()
	}
	return &AuthService{
		repo:                 repo,
		verifSvc:             verifSvc,
		jwtSvc:               jwtSvc,
		tokenStore:           tokenStore,
		redis:                redisClient,
		cfg:                  cfg,
		refreshLockOptions:   refreshSessionLockOptions(cfg),
		refreshLockRetryWait: refreshSessionRetryInterval(cfg),
		refreshLockTimeout:   refreshSessionLockTimeout(cfg),
		logger:               logger,
	}
}

// SendCode 发送验证码。
func (s *AuthService) SendCode(ctx context.Context, req *SendCodeRequest) (SendCodeResponse, error) {
	normalized := normalizeIdentifier(req.IdentifierType, req.Identifier)
	if err := validateIdentifier(req.IdentifierType, normalized); err != nil {
		return SendCodeResponse{}, errcode.ErrBadRequest.WithMsg(err.Error())
	}

	exists := s.repo.IdentifierExists(ctx, req.IdentifierType, normalized)
	switch req.Scene {
	case SceneRegister:
		if exists {
			return SendCodeResponse{}, errcode.ErrIdentifierExists
		}
	case SceneLogin, SceneResetPassword:
		if !exists {
			return SendCodeResponse{}, errcode.ErrIdentifierNotFound
		}
	}

	result, err := s.verifSvc.SendCode(ctx, req.Scene, normalized)
	if err != nil {
		s.logger.Error("发送验证码失败", zap.String("scene", string(req.Scene)), zap.String("identifier", normalized), zap.Error(err))
		return SendCodeResponse{}, errcode.ErrInternal.WithMsg("发送验证码失败")
	}

	return SendCodeResponse{
		Identifier:    result.Identifier,
		Scene:         result.Scene,
		ExpireSeconds: result.ExpireSeconds,
	}, nil
}

// Register 注册新用户。
func (s *AuthService) Register(ctx context.Context, req *RegisterRequest, clientInfo ClientInfo) (AuthResponse, error) {
	if !req.AgreeTerms {
		return AuthResponse{}, errcode.ErrTermsNotAccepted
	}

	normalized := normalizeIdentifier(req.IdentifierType, req.Identifier)
	if err := validateIdentifier(req.IdentifierType, normalized); err != nil {
		return AuthResponse{}, errcode.ErrBadRequest.WithMsg(err.Error())
	}

	if s.repo.IdentifierExists(ctx, req.IdentifierType, normalized) {
		return AuthResponse{}, errcode.ErrIdentifierExists
	}

	checkResult := s.verifSvc.Verify(ctx, SceneRegister, normalized, req.Code)
	if err := ensureVerificationSuccess(checkResult); err != nil {
		return AuthResponse{}, err
	}

	var passwordHash *string
	if req.Password != "" {
		if err := validatePassword(req.Password, s.cfg.Password); err != nil {
			return AuthResponse{}, errcode.ErrBadRequest.WithMsg(err.Error())
		}
		hash, err := bcrypt.GenerateFromPassword([]byte(req.Password), s.cfg.Password.BcryptCost)
		if err != nil {
			s.logger.Error("密码哈希失败", zap.String("identifier", normalized), zap.Error(err))
			return AuthResponse{}, errcode.ErrInternal.WithMsg("密码哈希失败")
		}
		h := string(hash)
		passwordHash = &h
	}

	user := &User{
		Nickname:     generateNickname(s.logger),
		PasswordHash: passwordHash,
	}
	switch req.IdentifierType {
	case IdentifierPhone:
		user.Phone = &normalized
	case IdentifierEmail:
		user.Email = &normalized
	}

	if err := s.repo.CreateUser(ctx, user); err != nil {
		s.logger.Error("创建用户失败", zap.String("identifier", normalized), zap.Error(err))
		return AuthResponse{}, errcode.ErrInternal.WithMsg("创建用户失败")
	}

	tokenPair, err := s.jwtSvc.IssueTokenPair(user)
	if err != nil {
		s.logger.Error("颁发令牌失败", zap.Uint64("userID", user.ID), zap.Error(err))
		return AuthResponse{}, errcode.ErrInternal.WithMsg("颁发令牌失败")
	}

	if err := s.tokenStore.StoreToken(ctx, user.ID, tokenPair.RefreshTokenID, s.cfg.Jwt.RefreshTokenTTL); err != nil {
		s.logger.Error("持久化刷新令牌失败", zap.Uint64("userID", user.ID), zap.Error(err))
		return AuthResponse{}, errcode.ErrInternal.WithMsg("持久化刷新令牌失败")
	}
	s.recordLoginLog(ctx, user.ID, normalized, "REGISTER", LoginStatusSuccess, clientInfo)

	return AuthResponse{
		User:  mapUserToResponse(user),
		Token: mapTokenToResponse(tokenPair),
	}, nil
}

// Login 用户登录。支持密码登录和验证码登录两种方式。
func (s *AuthService) Login(ctx context.Context, req *LoginRequest, clientInfo ClientInfo) (AuthResponse, error) {
	normalized := normalizeIdentifier(req.IdentifierType, req.Identifier)
	if err := validateIdentifier(req.IdentifierType, normalized); err != nil {
		return AuthResponse{}, errcode.ErrBadRequest.WithMsg(err.Error())
	}

	user, err := s.repo.FindUserByIdentifier(ctx, req.IdentifierType, normalized)
	if err != nil {
		s.logger.Warn("登录查找用户失败", zap.String("identifier", normalized), zap.Error(err))
		return AuthResponse{}, errcode.ErrIdentifierNotFound
	}

	channel := ChannelPassword
	if req.Code != "" {
		channel = ChannelCode
		checkResult := s.verifSvc.Verify(ctx, SceneLogin, normalized, req.Code)
		if vErr := ensureVerificationSuccess(checkResult); vErr != nil {
			s.recordLoginLog(ctx, user.ID, normalized, channel, LoginStatusFailed, clientInfo)
			return AuthResponse{}, vErr
		}
	} else {
		if req.Password == "" || user.PasswordHash == nil {
			s.recordLoginLog(ctx, user.ID, normalized, channel, LoginStatusFailed, clientInfo)
			return AuthResponse{}, errcode.ErrInvalidCredentials
		}
		if cmpErr := bcrypt.CompareHashAndPassword([]byte(*user.PasswordHash), []byte(req.Password)); cmpErr != nil {
			s.logger.Warn("密码登录失败：密码不匹配", zap.Uint64("userID", user.ID), zap.String("identifier", normalized), zap.String("ip", clientInfo.IP), zap.Error(cmpErr))
			s.recordLoginLog(ctx, user.ID, normalized, channel, LoginStatusFailed, clientInfo)
			return AuthResponse{}, errcode.ErrInvalidCredentials
		}
	}

	tokenPair, err := s.jwtSvc.IssueTokenPair(user)
	if err != nil {
		s.logger.Error("颁发令牌失败", zap.Uint64("userID", user.ID), zap.Error(err))
		return AuthResponse{}, errcode.ErrInternal.WithMsg("颁发令牌失败")
	}

	if err := s.tokenStore.StoreToken(ctx, user.ID, tokenPair.RefreshTokenID, s.cfg.Jwt.RefreshTokenTTL); err != nil {
		s.logger.Error("持久化刷新令牌失败", zap.Uint64("userID", user.ID), zap.Error(err))
		return AuthResponse{}, errcode.ErrInternal.WithMsg("持久化刷新令牌失败")
	}
	s.recordLoginLog(ctx, user.ID, normalized, channel, LoginStatusSuccess, clientInfo)

	return AuthResponse{
		User:  mapUserToResponse(user),
		Token: mapTokenToResponse(tokenPair),
	}, nil
}

// Refresh 刷新令牌对（使用 refresh token 换取新的 access token + refresh token）。
func (s *AuthService) Refresh(ctx context.Context, req *TokenRefreshRequest) (AuthResponse, error) {
	claims, err := s.jwtSvc.ValidateToken(req.RefreshToken)
	if err != nil {
		return AuthResponse{}, errcode.ErrRefreshTokenInvalid
	}

	jwtClaims, ok := claims.(*JwtClaims)
	if !ok || jwtClaims.TokenKind != tokenKindRefresh {
		return AuthResponse{}, errcode.ErrRefreshTokenInvalid
	}
	_, release, appErr := s.acquireRefreshSessionLock(ctx, jwtClaims.UID)
	if appErr != nil {
		return AuthResponse{}, appErr
	}
	defer release()
	if !s.tokenStore.IsTokenValid(ctx, jwtClaims.UID, jwtClaims.ID) {
		return AuthResponse{}, errcode.ErrRefreshTokenInvalid
	}

	if revokeErr := s.tokenStore.RevokeToken(ctx, jwtClaims.UID, jwtClaims.ID); revokeErr != nil {
		s.logger.Error("吊销刷新令牌失败", zap.Uint64("userID", jwtClaims.UID), zap.String("tokenID", jwtClaims.ID), zap.Error(revokeErr))
		return AuthResponse{}, errcode.ErrInternal.WithMsg("吊销刷新令牌失败")
	}

	user, err := s.repo.FindUserByID(ctx, claims.UserID())
	if err != nil {
		s.logger.Warn("Refresh查找用户失败", zap.Uint64("userID", claims.UserID()), zap.Error(err))
		return AuthResponse{}, errcode.ErrIdentifierNotFound
	}

	tokenPair, err := s.jwtSvc.IssueTokenPair(user)
	if err != nil {
		s.logger.Error("颁发令牌失败", zap.Uint64("userID", user.ID), zap.Error(err))
		return AuthResponse{}, errcode.ErrInternal.WithMsg("颁发令牌失败")
	}
	if err := s.tokenStore.StoreToken(ctx, user.ID, tokenPair.RefreshTokenID, s.cfg.Jwt.RefreshTokenTTL); err != nil {
		s.logger.Error("持久化刷新令牌失败", zap.Uint64("userID", user.ID), zap.Error(err))
		return AuthResponse{}, errcode.ErrInternal.WithMsg("持久化刷新令牌失败")
	}

	return AuthResponse{
		User:  mapUserToResponse(user),
		Token: mapTokenToResponse(tokenPair),
	}, nil
}

// Logout 退出登录，吊销传入的 refresh token。
func (s *AuthService) Logout(ctx context.Context, req *TokenRefreshRequest) {
	claims, err := s.jwtSvc.ValidateToken(req.RefreshToken)
	if err != nil || claims.TokenType() != tokenKindRefresh {
		return
	}
	if jwtClaims, ok := claims.(*JwtClaims); ok {
		if err := s.tokenStore.RevokeToken(ctx, jwtClaims.UID, jwtClaims.ID); err != nil {
			s.logger.Warn("登出时吊销刷新令牌失败", zap.Uint64("userID", jwtClaims.UID), zap.String("tokenID", jwtClaims.ID), zap.Error(err))
		}
	}
}

// ResetPassword 重置密码。需要先通过验证码验证身份。
func (s *AuthService) ResetPassword(ctx context.Context, req *PasswordResetRequest) error {
	normalized := normalizeIdentifier(req.IdentifierType, req.Identifier)
	if err := validateIdentifier(req.IdentifierType, normalized); err != nil {
		return errcode.ErrBadRequest.WithMsg(err.Error())
	}

	user, err := s.repo.FindUserByIdentifier(ctx, req.IdentifierType, normalized)
	if err != nil {
		s.logger.Warn("重置密码查找用户失败", zap.String("identifier", normalized), zap.Error(err))
		return errcode.ErrIdentifierNotFound
	}

	checkResult := s.verifSvc.Verify(ctx, SceneResetPassword, normalized, req.Code)
	if vErr := ensureVerificationSuccess(checkResult); vErr != nil {
		return vErr
	}

	if pwErr := validatePassword(req.NewPassword, s.cfg.Password); pwErr != nil {
		return errcode.ErrBadRequest.WithMsg(pwErr.Error())
	}

	hash, err := bcrypt.GenerateFromPassword([]byte(req.NewPassword), s.cfg.Password.BcryptCost)
	if err != nil {
		s.logger.Error("密码哈希失败", zap.Error(err))
		return errcode.ErrInternal.WithMsg("密码哈希失败")
	}

	_, release, appErr := s.acquireRefreshSessionLock(ctx, user.ID)
	if appErr != nil {
		return appErr
	}
	defer release()

	if err := s.repo.UpdatePassword(ctx, user.ID, string(hash)); err != nil {
		s.logger.Error("更新密码失败", zap.Uint64("userID", user.ID), zap.Error(err))
		return errcode.ErrInternal.WithMsg("更新密码失败")
	}
	if err := s.tokenStore.RevokeAll(ctx, user.ID); err != nil {
		s.logger.Error("吊销刷新令牌失败", zap.Uint64("userID", user.ID), zap.Error(err))
		return errcode.ErrInternal.WithMsg("吊销刷新令牌失败")
	}
	return nil
}

// acquireRefreshSessionLock 获取用户 refresh token 会话锁。
func (s *AuthService) acquireRefreshSessionLock(ctx context.Context, userID uint64) (*redislock.Lock, context.CancelFunc, error) {
	if s.redis == nil {
		return nil, nil, errcode.ErrInternal.WithMsg("Redis 客户端不可用")
	}

	acquireCtx := ctx
	var cancel context.CancelFunc
	if s.refreshLockTimeout > 0 {
		acquireCtx, cancel = context.WithTimeout(ctx, s.refreshLockTimeout)
	}

	lock, err := redislock.AcquireWithRetry(
		acquireCtx,
		s.redis,
		refreshSessionLockKey(userID),
		s.refreshLockOptions,
		s.refreshLockRetryWait,
		s.logger,
	)
	if cancel != nil {
		cancel()
	}
	if err != nil {
		s.logger.Error("获取刷新会话锁失败", zap.Uint64("userID", userID), zap.Error(err))
		return nil, nil, errcode.ErrInternal.WithMsg("获取刷新会话锁失败")
	}
	return lock, func() {
		lock.Release()
	}, nil
}

// CurrentUser 返回当前登录用户的资料。
func (s *AuthService) CurrentUser(ctx context.Context, userID uint64) (AuthUserResponse, error) {
	user, err := s.repo.FindUserByID(ctx, userID)
	if err != nil {
		s.logger.Warn("CurrentUser查找用户失败", zap.Uint64("userID", userID), zap.Error(err))
		return AuthUserResponse{}, errcode.ErrIdentifierNotFound
	}
	return mapUserToResponse(user), nil
}

// recordLoginLog 写入登录审计日志（异步、失败不阻塞主流程）。
func (s *AuthService) recordLoginLog(ctx context.Context, userID uint64, identifier, channel, status string, client ClientInfo) {
	log := LoginLog{
		Identifier: identifier,
		Channel:    channel,
		Status:     status,
	}
	if userID != 0 {
		log.UserID = &userID
	}
	if client.IP != "" {
		log.IP = &client.IP
	}
	if client.UserAgent != "" {
		log.UserAgent = &client.UserAgent
	}
	s.repo.RecordLoginLog(ctx, &log)
}

// ============================================================================
// 纯函数
// ============================================================================

// validateIdentifier 校验用户标识格式是否合法。
func validateIdentifier(idType IdentifierType, identifier string) error {
	switch idType {
	case IdentifierPhone:
		if !phoneRegex.MatchString(identifier) {
			return fmt.Errorf("手机号格式无效")
		}
	case IdentifierEmail:
		if !emailRegex.MatchString(identifier) {
			return fmt.Errorf("邮箱格式无效")
		}
	}
	return nil
}

// validatePassword 校验密码是否满足强度策略。
func validatePassword(password string, cfg config.PasswordConfig) error {
	if len(password) < cfg.MinLength {
		return fmt.Errorf("密码长度至少为 %d 个字符", cfg.MinLength)
	}
	hasLetter, hasDigit := false, false
	for _, ch := range password {
		if unicode.IsLetter(ch) {
			hasLetter = true
		}
		if unicode.IsDigit(ch) {
			hasDigit = true
		}
	}
	if !hasLetter {
		return fmt.Errorf("密码必须包含至少一个字母")
	}
	if !hasDigit {
		return fmt.Errorf("密码必须包含至少一个数字")
	}
	return nil
}

// normalizeIdentifier 规范化用户标识。
func normalizeIdentifier(idType IdentifierType, identifier string) string {
	identifier = strings.TrimSpace(identifier)
	if idType == IdentifierEmail {
		identifier = strings.ToLower(identifier)
	}
	return identifier
}

// ensureVerificationSuccess 将验证码校验结果转换为业务错误。
func ensureVerificationSuccess(result *VerificationCheckResult) error {
	if result.Success {
		return nil
	}
	switch result.Status {
	case StatusNotFound, StatusExpired:
		return errcode.ErrVerificationNotFound
	case StatusMismatch:
		return errcode.ErrVerificationMismatch
	case StatusTooManyAttempts:
		return errcode.ErrVerificationTooManyAttempts
	default:
		return errcode.ErrVerificationNotFound
	}
}

// generateNickname 生成随机昵称。
func generateNickname(logger *zap.Logger) string {
	const charset = "abcdefghijklmnopqrstuvwxyz0123456789"
	suffix := make([]byte, 8)
	for i := range suffix {
		n, err := randomInt(int64(len(charset)))
		if err != nil {
			logger.Warn("生成昵称安全随机数失败", zap.Error(err))
			n = 0
		}
		suffix[i] = charset[n]
	}
	return "知光用户" + string(suffix)
}

// mapUserToResponse 将领域模型 User 映射为响应 DTO AuthUserResponse。
//
// 安全说明：User 中包含 PasswordHash 字段（json:"-"不会序列化），
// 但 mapUserToResponse 只复制非敏感字段，确保密码哈希永远不会出现在 API 响应中。
func mapUserToResponse(user *User) AuthUserResponse {
	return AuthUserResponse{
		ID:       user.ID,
		Nickname: user.Nickname,
		Avatar:   user.Avatar,
		Phone:    user.Phone,
		ZgID:     user.ZgID,
		Birthday: user.Birthday,
		School:   user.School,
		Bio:      user.Bio,
		Gender:   user.Gender,
		TagsJSON: user.TagsJSON,
	}
}

// mapTokenToResponse 将 TokenPair 映射为 TokenResponse DTO。
//
// 注意：TokenPair.RefreshTokenID 字段的 json 标签为 "-"（仅内部使用），
// 映射时会忽略该字段，不会暴露刷新令牌 ID 给前端。
func mapTokenToResponse(pair *TokenPair) TokenResponse {
	return TokenResponse{
		AccessToken:           pair.AccessToken,
		AccessTokenExpiresAt:  pair.AccessTokenExpiresAt,
		RefreshToken:          pair.RefreshToken,
		RefreshTokenExpiresAt: pair.RefreshTokenExpiresAt,
	}
}
