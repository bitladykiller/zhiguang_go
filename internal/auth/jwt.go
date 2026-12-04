package auth

import (
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"

	"github.com/zhiguang/app/pkg/config"
	"github.com/zhiguang/app/pkg/middleware"
)

// JwtService 负责使用 RS256 签名创建和校验 JWT。
//
// 设计决策：
//   - 使用 RS256（非对称签名）而非 HS256（对称签名）：
//   - 公钥可以安全分发给其他微服务或前端 SDK 用于本地校验
//   - 私钥仅在当前服务持有，降低了密钥泄漏的影响范围
//   - 双令牌模式：短期 access token + 长期 refresh token 的组合
//   - 刷新令牌使用 Redis 白名单管理，支持主动吊销
//   - Access Token 中嵌入用户昵称（Nickname），避免每次请求都查一次数据库
type JwtService struct {
	privateKey *rsa.PrivateKey
	publicKey  *rsa.PublicKey
	config     *config.JwtConfig
}

// NewJwtService 从配置指定的路径加载 RSA 密钥，并创建 JwtService。
func NewJwtService(cfg *config.JwtConfig) (*JwtService, error) {
	privateKey, err := loadPrivateKey(cfg.PrivateKeyPath)
	if err != nil {
		return nil, fmt.Errorf("从 %s 加载私钥失败: %w", cfg.PrivateKeyPath, err)
	}

	publicKey, err := loadPublicKey(cfg.PublicKeyPath)
	if err != nil {
		return nil, fmt.Errorf("从 %s 加载公钥失败: %w", cfg.PublicKeyPath, err)
	}

	return &JwtService{
		privateKey: privateKey,
		publicKey:  publicKey,
		config:     cfg,
	}, nil
}

// IssueTokenPair 生成访问令牌（短期）和刷新令牌（长期）。
func (s *JwtService) IssueTokenPair(user *User) (*TokenPair, error) {
	refreshTokenID := uuid.New().String()
	now := time.Now()
	accessExpiresAt := now.Add(s.config.AccessTokenTTL)
	refreshExpiresAt := now.Add(s.config.RefreshTokenTTL)

	accessToken, err := s.encode(user, now, accessExpiresAt, "access", uuid.New().String())
	if err != nil {
		return nil, fmt.Errorf("颁发令牌对: 编码 access token: %w", err)
	}

	refreshToken, err := s.encode(user, now, refreshExpiresAt, tokenKindRefresh, refreshTokenID)
	if err != nil {
		return nil, fmt.Errorf("颁发令牌对: 编码 refresh token: %w", err)
	}

	return &TokenPair{
		AccessToken:           accessToken,
		AccessTokenExpiresAt:  accessExpiresAt,
		RefreshToken:          refreshToken,
		RefreshTokenExpiresAt: refreshExpiresAt,
		RefreshTokenID:        refreshTokenID,
	}, nil
}

// ValidateToken 使用 RS256 公钥校验并解析 JWT 字符串。
func (s *JwtService) ValidateToken(tokenStr string) (middleware.TokenClaims, error) {
	token, err := jwt.ParseWithClaims(tokenStr, &JwtClaims{}, func(token *jwt.Token) (interface{}, error) {
		if _, ok := token.Method.(*jwt.SigningMethodRSA); !ok {
			return nil, fmt.Errorf("意外的签名方法: %v", token.Header["alg"])
		}
		return s.publicKey, nil
	})
	if err != nil {
		return nil, fmt.Errorf("验证令牌: 解析: %w", err)
	}

	if claims, ok := token.Claims.(*JwtClaims); ok && token.Valid {
		return claims, nil
	}

	return nil, fmt.Errorf("无效的令牌")
}

// encode 根据自定义 claims 生成带 RS256 签名的 JWT 字符串。
func (s *JwtService) encode(user *User, issuedAt, expiresAt time.Time, tokenType, tokenID string) (string, error) {
	claims := &JwtClaims{
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    s.config.Issuer,
			IssuedAt:  jwt.NewNumericDate(issuedAt),
			ExpiresAt: jwt.NewNumericDate(expiresAt),
			Subject:   strconv.FormatUint(user.ID, 10),
			ID:        tokenID,
		},
		UID:       user.ID,
		TokenKind: tokenType,
		Nickname:  user.Nickname,
	}

	token := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
	token.Header["kid"] = s.config.KeyID

	return token.SignedString(s.privateKey)
}

// loadPrivateKey 读取 PEM 编码的 RSA 私钥文件并解析为 Go 的 rsa.PrivateKey。
func loadPrivateKey(path string) (*rsa.PrivateKey, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("加载私钥: 读取文件: %w", err)
	}

	block, _ := pem.Decode(data)
	if block == nil {
		return nil, fmt.Errorf("未找到 PEM 块")
	}

	// 先尝试解析 PKCS#8（较新的标准格式）
	key, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		// 如果失败则回退到 PKCS#1（较旧格式）
		key, err = x509.ParsePKCS1PrivateKey(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("解析私钥失败: %w", err)
		}
	}

	rsaKey, ok := key.(*rsa.PrivateKey)
	if !ok {
		return nil, fmt.Errorf("密钥不是 RSA 私钥")
	}

	return rsaKey, nil
}

// loadPublicKey 读取 PEM 编码的 RSA 公钥并解析为 Go 的 rsa.PublicKey。
func loadPublicKey(path string) (*rsa.PublicKey, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	block, _ := pem.Decode(data)
	if block == nil {
		return nil, fmt.Errorf("未找到 PEM 块")
	}

	key, err := x509.ParsePKIXPublicKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("解析公钥失败: %w", err)
	}

	rsaKey, ok := key.(*rsa.PublicKey)
	if !ok {
		return nil, fmt.Errorf("密钥不是 RSA 公钥")
	}

	return rsaKey, nil
}
