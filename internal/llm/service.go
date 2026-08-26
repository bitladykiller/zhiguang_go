// Package llm 封装大模型能力：内容描述生成与基于向量检索的 RAG 流式问答。
package llm

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"go.uber.org/zap"

	"github.com/zhiguang/app/pkg/config"
)

type KnowPostDescriptionService struct {
	cfg    *config.LLMConfig
	client *http.Client
	logger *zap.Logger
}

func NewKnowPostDescriptionService(cfg *config.LLMConfig, logger *zap.Logger) (*KnowPostDescriptionService, error) {
	if cfg == nil {
		return nil, fmt.Errorf("llm config is nil")
	}
	timeout := 30 * time.Second
	if cfg.TimeoutMs > 0 {
		timeout = time.Duration(cfg.TimeoutMs) * time.Millisecond
	}
	if cfg.DeepSeek.APIKey == "" && logger != nil {
		logger.Warn("llm deepseek api_key is empty, description service will fail at runtime")
	}
	return &KnowPostDescriptionService{
		cfg:    cfg,
		client: &http.Client{Timeout: timeout},
		logger: logger,
	}, nil
}

func (s *KnowPostDescriptionService) SuggestDescription(ctx context.Context, title, content string) (string, error) {
	maxLen := 2000
	if s.cfg != nil && s.cfg.MaxContentLen > 0 {
		maxLen = s.cfg.MaxContentLen
	}
	// 按 rune 截断，避免截断多字节 UTF-8 字符产生无效的字节序列
	if runes := []rune(content); len(runes) > maxLen {
		content = string(runes[:maxLen])
	}

	maxTokens := 100
	if s.cfg != nil && s.cfg.MaxTokens > 0 {
		maxTokens = s.cfg.MaxTokens
	}

	systemPrompt := "你是一个专业的内容摘要助手，请用简洁的语言为以下文章生成一段不超过50字的摘要描述。"
	if s.cfg != nil && s.cfg.SystemPrompt != "" {
		systemPrompt = s.cfg.SystemPrompt
	}

	userPrompt := fmt.Sprintf("标题：%s\n内容：%s\n\n请生成不超过50字的摘要：", title, content)
	var reqBody map[string]interface{}
	if s.cfg.DeepSeek.APIStyle == "responses" {
		reqBody = map[string]interface{}{
			"model":             s.cfg.DeepSeek.Model,
			"instructions":      systemPrompt,
			"input":             userPrompt,
			"temperature":       s.cfg.DeepSeek.Temperature,
			"max_output_tokens": maxTokens,
		}
	} else {
		reqBody = map[string]interface{}{
			"model": s.cfg.DeepSeek.Model,
			"messages": []map[string]string{
				{"role": "system", "content": systemPrompt},
				{"role": "user", "content": userPrompt},
			},
			"temperature": s.cfg.DeepSeek.Temperature,
			"max_tokens":  maxTokens,
		}
	}

	jsonBody, err := json.Marshal(reqBody)
	if err != nil {
		return "", fmt.Errorf("suggest description: marshal request: %w", err)
	}

	endpoint, err := descriptionEndpoint(s.cfg.DeepSeek)
	if err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(jsonBody))
	if err != nil {
		return "", fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+s.cfg.DeepSeek.APIKey)

	resp, err := s.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("deepseek api: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", fmt.Errorf("suggest description: read response: %w", err)
	}

	var result struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
		Error *struct {
			Message string `json:"message"`
		} `json:"error"`
	}

	if err := json.Unmarshal(body, &result); err != nil {
		return "", fmt.Errorf("parse response: %w", err)
	}

	if result.Error != nil {
		return "", fmt.Errorf("api error: %s", result.Error.Message)
	}

	if len(result.Choices) > 0 {
		return strings.TrimSpace(result.Choices[0].Message.Content), nil
	}

	var responsesResult struct {
		OutputText string `json:"output_text"`
		Output     []struct {
			Content []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
		} `json:"output"`
	}
	if err := json.Unmarshal(body, &responsesResult); err != nil {
		return "", fmt.Errorf("parse responses api result: %w", err)
	}
	if text := strings.TrimSpace(responsesResult.OutputText); text != "" {
		return text, nil
	}
	for _, output := range responsesResult.Output {
		for _, content := range output.Content {
			if content.Type == "output_text" || content.Type == "text" {
				if text := strings.TrimSpace(content.Text); text != "" {
					return text, nil
				}
			}
		}
	}
	if s.cfg.DeepSeek.APIStyle != "responses" {
		return "", fmt.Errorf("no choices returned")
	}
	return "", fmt.Errorf("no text returned")
}

func descriptionEndpoint(cfg config.DeepSeekConfig) (string, error) {
	baseURL := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if baseURL == "" {
		return "", fmt.Errorf("llm base_url is empty")
	}
	if _, err := url.ParseRequestURI(baseURL); err != nil {
		return "", fmt.Errorf("parse llm base_url: %w", err)
	}
	switch cfg.APIStyle {
	case "", "chat_completions":
		return apiEndpoint(baseURL, "chat/completions"), nil
	case "responses":
		return apiEndpoint(baseURL, "responses"), nil
	default:
		return "", fmt.Errorf("unsupported llm api_style %q", cfg.APIStyle)
	}
}

func apiEndpoint(baseURL, path string) string {
	if strings.HasSuffix(baseURL, "/v1") {
		return baseURL + "/" + path
	}
	return baseURL + "/v1/" + path
}

type RagQueryService struct {
	llmCfg *config.LLMConfig
	esURL  string
}

func NewRagQueryService(llmCfg *config.LLMConfig, esURL string) *RagQueryService {
	return &RagQueryService{llmCfg: llmCfg, esURL: esURL}
}

func (s *RagQueryService) Query(ctx context.Context, postID uint64, question string, streamChan chan<- string) error {
	defer close(streamChan)
	// TODO: implement real RAG retrieval + LLM streaming generation
	// Current implementation is a placeholder that returns a fixed message.

	if err := ctx.Err(); err != nil {
		return err
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case streamChan <- "data: {\"token\": \"RAG 问答系统已就绪，等待接入向量检索和流式生成。\"}\n\n":
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case streamChan <- "data: [DONE]\n\n":
	}

	return nil
}
