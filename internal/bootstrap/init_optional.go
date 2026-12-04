package bootstrap

import (
	"strings"

	"go.uber.org/zap"

	"github.com/zhiguang/app/internal/llm"
	"github.com/zhiguang/app/internal/storage"
	"github.com/zhiguang/app/pkg/config"
)

// initLLM 创建 LLM 模块的服务栈（可选，配置不完整时降级）。
func initLLM(cfg *config.Config, logger *zap.Logger) *llm.LlmHandler {
	descSvc := buildDescriptionService(cfg, logger)
	ragQuerySvc := buildRagQueryService(cfg, logger)
	return llm.NewLlmHandler(descSvc, ragQuerySvc, logger)
}

// initStorage 创建 OSS 存储模块的服务栈（可选，配置不完整时降级）。
func initStorage(cfg *config.Config, logger *zap.Logger) *storage.StorageHandler {
	ossSvc := buildOssService(cfg, logger)
	return storage.NewStorageHandler(ossSvc)
}

// buildDescriptionService 根据配置创建 AI 摘要生成服务。
func buildDescriptionService(cfg *config.Config, logger *zap.Logger) *llm.KnowPostDescriptionService {
	if !isOptionalEnabled(cfg.LLM.Enabled) {
		logger.Warn("LLM 摘要服务已禁用: 显式禁用")
		return nil
	}
	if strings.TrimSpace(cfg.LLM.DeepSeek.APIKey) == "" ||
		strings.TrimSpace(cfg.LLM.DeepSeek.BaseURL) == "" ||
		strings.TrimSpace(cfg.LLM.DeepSeek.Model) == "" {
		logger.Warn("LLM 摘要服务已禁用: DeepSeek 配置不完整")
		return nil
	}
	svc, err := llm.NewKnowPostDescriptionService(&cfg.LLM, logger)
	if err != nil {
		logger.Warn("LLM 摘要服务已禁用: 创建服务失败", zap.Error(err))
		return nil
	}
	return svc
}

// buildRagQueryService 根据配置创建 RAG 问答服务。
func buildRagQueryService(cfg *config.Config, logger *zap.Logger) *llm.RagQueryService {
	if !isOptionalEnabled(cfg.LLM.Enabled) {
		logger.Warn("RAG 问答服务已禁用: 显式禁用")
		return nil
	}
	if !hasElasticsearchConfig(cfg) {
		logger.Warn("RAG 问答服务已禁用: Elasticsearch 配置不完整")
		return nil
	}
	if strings.TrimSpace(cfg.LLM.OpenAI.APIKey) == "" || strings.TrimSpace(cfg.LLM.OpenAI.BaseURL) == "" {
		logger.Warn("RAG 问答服务已禁用: embedding 配置不完整")
		return nil
	}
	if strings.TrimSpace(cfg.LLM.DeepSeek.APIKey) == "" ||
		strings.TrimSpace(cfg.LLM.DeepSeek.BaseURL) == "" ||
		strings.TrimSpace(cfg.LLM.DeepSeek.Model) == "" {
		logger.Warn("RAG 问答服务已禁用: 聊天模型配置不完整")
		return nil
	}
	if len(cfg.Elasticsearch.URIs) == 0 {
		logger.Warn("RAG 问答服务已禁用: Elasticsearch URIs 为空")
		return nil
	}
	return llm.NewRagQueryService(&cfg.LLM, cfg.Elasticsearch.URIs[0])
}

// buildOssService 根据配置创建 OSS 存储服务。
func buildOssService(cfg *config.Config, logger *zap.Logger) *storage.OssStorageService {
	if !isOptionalEnabled(cfg.OSS.Enabled) {
		logger.Warn("存储服务已禁用: 显式禁用")
		return nil
	}
	if strings.TrimSpace(cfg.OSS.Endpoint) == "" ||
		strings.TrimSpace(cfg.OSS.AccessKeyID) == "" ||
		strings.TrimSpace(cfg.OSS.AccessKeySecret) == "" ||
		strings.TrimSpace(cfg.OSS.Bucket) == "" {
		logger.Warn("存储服务已禁用: OSS 配置不完整")
		return nil
	}

	ossSvc, err := storage.NewOssStorageService(&cfg.OSS)
	if err != nil {
		logger.Warn("初始化 OSS 服务失败", zap.Error(err))
		return nil
	}
	return ossSvc
}

// isOptionalEnabled 判断可选功能是否启用。
func isOptionalEnabled(enabled *bool) bool {
	return enabled == nil || *enabled
}
