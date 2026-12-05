package auth

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode"

	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
	"golang.org/x/crypto/bcrypt"
	"gorm.io/gorm"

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

// AuthService 编排账号认证与会话管理。
type AuthService struct {
	repo                 *AuthRepository
	jwtSvc               *JwtService
	tokenStore           RefreshTokenStore
	redis                *redis.Client
	cfg                  *config.AuthConfig
	refreshLockOptions   redislock.Options
	refreshLockRetryWait time.Duration
	refreshLockTimeout   time.Duration
	logger               *zap.Logger
}

func NewAuthService(
	repo *AuthRepository,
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

// Register 创建账号并签发令牌。
func (s *AuthService) Register(ctx context.Context, req *RegisterRequest, clientInfo ClientInfo) (AuthResponse, error) {
	if !req.AgreeTerms {
		return AuthResponse{}, errcode.ErrTermsNotAccepted
	}

	normalized := normalizeIdentifier(req.IdentifierType, req.Identifier)
	if err := validateIdentifier(req.IdentifierType, normalized); err != nil {
		return AuthResponse{}, errcode.ErrBadRequest.WithMsg(err.Error())
	}

	if err := validatePassword(req.Password, s.cfg.Password); err != nil {
		return AuthResponse{}, errcode.ErrBadRequest.WithMsg(err.Error())
	}

	if s.repo.IdentifierExists(ctx, req.IdentifierType, normalized) {
		return AuthResponse{}, errcode.ErrIdentifierExists
	}

	hash, err := bcrypt.GenerateFromPassword([]byte(req.Password), s.cfg.Password.BcryptCost)
	if err != nil {
		s.logger.Error("密码哈希失败", zap.Error(err))
		return AuthResponse{}, errcode.ErrInternal.WithMsg("密码哈希失败")
	}
	passwordHash := string(hash)

	user := &User{
		Nickname:     generateNickname(s.logger),
		PasswordHash: &passwordHash,
	}
	switch req.IdentifierType {
	case IdentifierPhone:
		user.Phone = &normalized
	case IdentifierEmail:
		user.Email = &normalized
	}

	if err := s.repo.CreateUser(ctx, user); err != nil {
		if errors.Is(err, gorm.ErrDuplicatedKey) {
			return AuthResponse{}, errcode.ErrIdentifierExists
		}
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

// Login 校验账号密码并签发令牌。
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

	if req.Password == "" || user.PasswordHash == nil ||
		bcrypt.CompareHashAndPassword([]byte(*user.PasswordHash), []byte(req.Password)) != nil {
		s.recordLoginLog(ctx, user.ID, normalized, ChannelPassword, LoginStatusFailed, clientInfo)
		return AuthResponse{}, errcode.ErrInvalidCredentials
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
	s.recordLoginLog(ctx, user.ID, normalized, ChannelPassword, LoginStatusSuccess, clientInfo)

	return AuthResponse{
		User:  mapUserToResponse(user),
		Token: mapTokenToResponse(tokenPair),
	}, nil
}

// Refresh 按用户加锁，串行校验并轮换刷新令牌。
// 旧令牌先吊销，后续签发或持久化失败时，客户端需要重新登录。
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
//
// 这是尽力而为的操作：即使 token 已过期或格式非法也不会返回错误。
// 调用方不需要针对错误做特殊处理。
//
// 参数：
//   - req: 包含需要吊销的 refresh token 的请求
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

// acquireRefreshSessionLock 获取用户会话刷新锁。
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
//
// 参数：
//   - userID: 用户 ID（从 JWT claims 中获取）
//
// 返回值：
//   - AuthUserResponse: 用户公开资料（不含密码哈希）
//   - *errcode.AppError: 用户不存在时返回 404
func (s *AuthService) CurrentUser(ctx context.Context, userID uint64) (AuthUserResponse, error) {
	user, err := s.repo.FindUserByID(ctx, userID)
	if err != nil {
		s.logger.Warn("CurrentUser查找用户失败", zap.Uint64("userID", userID), zap.Error(err))
		return AuthUserResponse{}, errcode.ErrIdentifierNotFound
	}
	return mapUserToResponse(user), nil
}

// recordLoginLog 写入登录审计日志（异步、失败不阻塞主流程）。
//
// 参数：
//   - userID: 用户 ID（登录失败时可能为 0）
//   - identifier: 登录使用的标识（手机号/邮箱）
//   - channel: 登录渠道（PASSWORD / REGISTER）
//   - status: 登录结果（SUCCESS / FAILED）
//   - client: 客户端 IP 和 User-Agent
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

// validateIdentifier 根据标识类型校验规范化后的手机号或邮箱。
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
	default:
		return fmt.Errorf("账号类型无效")
	}
	return nil
}

// validatePassword 校验最小长度，并要求密码包含字母和数字。
func validatePassword(password string, cfg config.PasswordConfig) error {
	if len(password) > 72 {
		return fmt.Errorf("密码不能超过 72 字节")
	}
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
//
// 规范规则：
//   - 所有类型：去除首尾空格
//   - 邮箱：转为小写（邮箱地址大小写不敏感）
//   - 手机号：不做额外格式化（仅去空格）
//
// 返回值：规范化后的标识字符串。
func normalizeIdentifier(idType IdentifierType, identifier string) string {
	identifier = strings.TrimSpace(identifier)
	if idType == IdentifierEmail {
		identifier = strings.ToLower(identifier)
	}
	return identifier
}

// generateNickname 生成带随机字母数字后缀的默认昵称。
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
