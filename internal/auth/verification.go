package auth

import (
	"context"
	"crypto/subtle"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/zhiguang/app/pkg/config"
	"github.com/zhiguang/app/pkg/redislock"
)

// 验证码相关 Redis 键前缀。
//
// 每种类型使用独立前缀，避免不同场景的验证码键冲突：
//   - code：存储实际验证码值
//   - interval：发送间隔锁，防止短时间内重复发送
//   - daily：每天发送次数计数
//   - attempts：验证尝试次数，用于暴力破解防护
const (
	prefixCode     = "vc:code:"
	prefixInterval = "vc:interval:"
	prefixDaily    = "vc:daily:"
	prefixAttempts = "vc:attempts:"
)

// VerificationService 负责管理验证码的完整生命周期。
//
// 功能特性：
//   - 生成具备密码学安全性的随机数字验证码（crypto/rand）
//   - Redis 存储 + TTL 自动过期
//   - 发送间隔限制：防止短信接口被频繁调用造成资损
//   - 每日发送上限：防止单个标识被大量发送验证码
//   - 验证尝试次数限制：防暴力枚举
type VerificationService struct {
	redis             *redis.Client
	config            *config.VerificationConfig
	sendLockOptions   redislock.Options
	sendLockRetryWait time.Duration
	operationTimeout  time.Duration
	logger            *zap.Logger
}

// NewVerificationService 创建验证码服务实例。
func NewVerificationService(redisClient *redis.Client, cfg *config.VerificationConfig, logger *zap.Logger) *VerificationService {
	if logger == nil {
		logger = zap.L()
	}
	return &VerificationService{
		redis:             redisClient,
		config:            cfg,
		sendLockOptions:   verificationSendLockOptions(cfg),
		sendLockRetryWait: verificationSendRetryInterval(cfg),
		operationTimeout:  verificationOperationTimeout(cfg),
		logger:            logger,
	}
}

// SendCode 生成密码学安全的随机数字验证码，写入 Redis，并返回基础元信息。
func (s *VerificationService) SendCode(ctx context.Context, scene VerificationScene, identifier string) (*SendCodeResult, error) {
	var cancel context.CancelFunc
	ctx, cancel = s.wrapWithTimeout(ctx)
	defer cancel()

	lock, err := redislock.AcquireWithRetry(
		ctx,
		s.redis,
		verificationFlowLockKey(scene, identifier),
		s.sendLockOptions,
		s.sendLockRetryWait,
		s.logger,
	)
	if err != nil {
		return nil, fmt.Errorf("发送验证码: 获取锁: %w", err)
	}
	defer lock.Release()

	// 检查发送间隔，防止短信轰炸
	intervalKey := fmt.Sprintf("%s%s:%s", prefixInterval, scene, identifier)
	exists, err := s.redis.Exists(ctx, intervalKey).Result()
	if err != nil {
		return nil, fmt.Errorf("发送验证码: 检查间隔: %w", err)
	}
	if exists > 0 {
		// 对调用方保持正常返回，避免暴露限流细节
		return &SendCodeResult{Identifier: identifier, Scene: scene, ExpireSeconds: int(s.config.TTL.Seconds())}, nil
	}

	// 检查每日发送上限
	dailyKey := fmt.Sprintf("%s%s:%s:%s", prefixDaily, scene, identifier, time.Now().Format("20060102"))
	dailyCount, err := s.redis.Get(ctx, dailyKey).Int()
	if err != nil && err != redis.Nil {
		return nil, fmt.Errorf("发送验证码: 获取日计数: %w", err)
	}
	if dailyCount >= s.config.DailyLimit {
		return nil, fmt.Errorf("daily limit exceeded")
	}

	// 生成验证码
	code := generateCode(s.config.CodeLength, s.logger)

	// 通过 pipeline 批量写入 Redis（验证码 + 间隔锁 + 日计数原子递增）
	codeKey := fmt.Sprintf("%s%s:%s", prefixCode, scene, identifier)
	pipe := s.redis.Pipeline()
	pipe.Set(ctx, codeKey, code, s.config.TTL)
	pipe.Set(ctx, intervalKey, "1", s.config.SendInterval)

	if _, err = pipe.Exec(ctx); err != nil {
		return nil, fmt.Errorf("发送验证码: pipeline 执行: %w", err)
	}

	// 日计数使用 Lua 脚本原子递增 + 首次设置过期，避免 INCR + EXPIRE 竞态
	if _, err = incrAndExpireScript.Run(ctx, s.redis, []string{dailyKey}, int(24*time.Hour/time.Second)).Result(); err != nil {
		return nil, fmt.Errorf("发送验证码: 递增日计数: %w", err)
	}

	// 重置尝试次数计数器（新验证码意味着新的尝试配额）
	attemptKey := fmt.Sprintf("%s%s:%s", prefixAttempts, scene, identifier)
	if err := s.redis.Del(ctx, attemptKey).Err(); err != nil {
		s.logger.Warn("重置尝试计数器失败", zap.String("attemptKey", attemptKey), zap.Error(err))
	}

	return &SendCodeResult{Identifier: identifier, Scene: scene, ExpireSeconds: int(s.config.TTL.Seconds())}, nil
}

// Verify 校验用户输入的验证码是否与 Redis 中保存的一致。
func (s *VerificationService) Verify(ctx context.Context, scene VerificationScene, identifier, code string) *VerificationCheckResult {
	var cancel context.CancelFunc
	ctx, cancel = s.wrapWithTimeout(ctx)
	defer cancel()

	lock, err := redislock.AcquireWithRetry(
		ctx,
		s.redis,
		verificationFlowLockKey(scene, identifier),
		s.sendLockOptions,
		s.sendLockRetryWait,
		s.logger,
	)
	if err != nil {
		return fail(StatusNotFound)
	}
	defer lock.Release()

	attemptKey := fmt.Sprintf("%s%s:%s", prefixAttempts, scene, identifier)
	codeKey := fmt.Sprintf("%s%s:%s", prefixCode, scene, identifier)

	// 原子操作：检查尝试次数 + 递增 + 获取验证码
	luaResult, err := verifyAndCountScript.Run(
		ctx, s.redis,
		[]string{attemptKey, codeKey},
		s.config.MaxAttempts, int(s.config.TTL.Seconds()),
	).StringSlice()

	if err != nil {
		return fail(StatusNotFound)
	}

	// luaResult[0] = 尝试次数（递增后），"-1" 表示已超限
	if len(luaResult) < 1 || luaResult[0] == "-1" {
		return fail(StatusTooManyAttempts)
	}

	// luaResult[1] = 验证码，空字符串表示不存在或已过期
	if len(luaResult) < 2 || luaResult[1] == "" {
		return fail(StatusNotFound)
	}

	// 常数时间比较：杜绝按字节短路的时序侧信道（虽有 MaxAttempts 限次，防御纵深零成本）。
	if subtle.ConstantTimeCompare([]byte(luaResult[1]), []byte(code)) != 1 {
		return fail(StatusMismatch)
	}

	// 成功后清理验证码和尝试次数
	if err := s.redis.Del(ctx, codeKey, attemptKey).Err(); err != nil {
		s.logger.Warn("验证成功后删除验证码/尝试键失败", zap.String("codeKey", codeKey), zap.String("attemptKey", attemptKey), zap.Error(err))
	}
	return success()
}

// generateCode 生成密码学安全的随机数字验证码。
func generateCode(length int, logger *zap.Logger) string {
	code := make([]byte, length)
	for i := range code {
		n, err := randomInt(10)
		if err != nil {
			logger.Warn("生成安全随机验证码数字失败", zap.Error(err))
			n = 0
		}
		code[i] = byte('0' + n)
	}
	return string(code)
}

// fail 构造一个失败状态的验证码检查结果。
func fail(status VerificationCodeStatus) *VerificationCheckResult {
	return &VerificationCheckResult{Success: false, Status: status}
}

// success 构造一个成功状态的验证码检查结果。
//
// 返回值:
//   - *VerificationCheckResult: Success=true，Status=StatusSuccess 的结果对象
func success() *VerificationCheckResult {
	return &VerificationCheckResult{Success: true, Status: StatusSuccess}
}

// wrapWithTimeout 为 context 设置超时，如果 operationTimeout 为 0 则透传原 context。
func (s *VerificationService) wrapWithTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if s.operationTimeout > 0 {
		return context.WithTimeout(ctx, s.operationTimeout)
	}
	return ctx, func() {}
}
