package auth

import (
	"context"
	"crypto/tls"
	"encoding/base64"
	"fmt"
	"net"
	"net/mail"
	"net/smtp"
	"strconv"
	"strings"
	"time"

	"github.com/zhiguang/app/pkg/config"
)

// CodeSender 是验证码的外部投递边界。业务层只依赖这个窄接口，
// 以后接入短信服务时无须重写验证码的生成、限流和校验逻辑。
type CodeSender interface {
	SendCode(ctx context.Context, recipient string, scene VerificationScene, code string, expiresIn time.Duration) error
}

// SMTPCodeSender 使用标准 SMTP 协议发送邮箱验证码。
type SMTPCodeSender struct {
	cfg  config.EmailConfig
	dial func(context.Context, string, string) (net.Conn, error)
}

// NewSMTPCodeSender 在功能关闭时返回 nil；配置完整性由启动期 Validate 保证。
func NewSMTPCodeSender(cfg config.EmailConfig) *SMTPCodeSender {
	if !cfg.Enabled {
		return nil
	}
	return &SMTPCodeSender{cfg: cfg, dial: (&net.Dialer{}).DialContext}
}

func (s *SMTPCodeSender) SendCode(ctx context.Context, recipient string, scene VerificationScene, code string, expiresIn time.Duration) error {
	if s == nil {
		return fmt.Errorf("email code sender is not configured")
	}
	if _, err := mail.ParseAddress(recipient); err != nil {
		return fmt.Errorf("parse recipient: %w", err)
	}

	addr := net.JoinHostPort(s.cfg.Host, strconv.Itoa(s.cfg.Port))
	dialCtx := ctx
	if s.cfg.DialTimeoutMs > 0 {
		var cancel context.CancelFunc
		dialCtx, cancel = context.WithTimeout(ctx, time.Duration(s.cfg.DialTimeoutMs)*time.Millisecond)
		defer cancel()
	}
	conn, err := s.dial(dialCtx, "tcp", addr)
	if err != nil {
		return fmt.Errorf("dial smtp server: %w", err)
	}
	defer conn.Close()

	tlsConfig := &tls.Config{ServerName: s.cfg.Host, MinVersion: tls.VersionTLS12, InsecureSkipVerify: s.cfg.InsecureSkipVerify} // #nosec G402 -- only configurable for private development servers
	if s.cfg.TLSMode == "implicit" {
		tlsConn := tls.Client(conn, tlsConfig)
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			return fmt.Errorf("smtp tls handshake: %w", err)
		}
		conn = tlsConn
	}

	client, err := smtp.NewClient(conn, s.cfg.Host)
	if err != nil {
		return fmt.Errorf("create smtp client: %w", err)
	}
	defer client.Quit()

	if s.cfg.TLSMode == "starttls" {
		if ok, _ := client.Extension("STARTTLS"); !ok {
			return fmt.Errorf("smtp server does not support STARTTLS")
		}
		if err := client.StartTLS(tlsConfig); err != nil {
			return fmt.Errorf("starttls: %w", err)
		}
	}

	if ok, _ := client.Extension("AUTH"); !ok {
		return fmt.Errorf("smtp server does not support authentication")
	}
	if err := client.Auth(smtp.PlainAuth("", s.cfg.Username, s.cfg.Password, s.cfg.Host)); err != nil {
		return fmt.Errorf("smtp authentication: %w", err)
	}

	fromAddress := mail.Address{Name: s.cfg.FromName, Address: s.cfg.From}
	from := fromAddress.String()
	if err := client.Mail(s.cfg.From); err != nil {
		return fmt.Errorf("smtp mail from: %w", err)
	}
	if err := client.Rcpt(recipient); err != nil {
		return fmt.Errorf("smtp recipient: %w", err)
	}

	w, err := client.Data()
	if err != nil {
		return fmt.Errorf("smtp data: %w", err)
	}
	_, writeErr := w.Write([]byte(emailMessage(from, recipient, scene, code, expiresIn)))
	closeErr := w.Close()
	if writeErr != nil {
		return fmt.Errorf("write smtp message: %w", writeErr)
	}
	if closeErr != nil {
		return fmt.Errorf("finish smtp message: %w", closeErr)
	}
	return nil
}

func emailMessage(from, recipient string, scene VerificationScene, code string, expiresIn time.Duration) string {
	minutes := int(expiresIn.Round(time.Minute).Minutes())
	if minutes <= 0 {
		minutes = 1
	}
	body := fmt.Sprintf("您的知光%s验证码是：%s。验证码将在 %d 分钟后失效，请勿向他人透露。", sceneName(scene), code, minutes)
	return strings.Join([]string{
		"From: " + from,
		"To: " + recipient,
		"Subject: " + mimeHeader("知光邮箱验证码"),
		"MIME-Version: 1.0",
		"Content-Type: text/plain; charset=UTF-8",
		"Content-Transfer-Encoding: 8bit",
		"",
		body,
		"",
	}, "\r\n")
}

func mimeHeader(value string) string {
	return "=?UTF-8?B?" + base64.StdEncoding.EncodeToString([]byte(value)) + "?="
}

func sceneName(scene VerificationScene) string {
	switch scene {
	case SceneRegister:
		return "注册"
	case SceneLogin:
		return "登录"
	case SceneResetPassword:
		return "重置密码"
	default:
		return "验证"
	}
}
