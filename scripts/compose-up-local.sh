#!/usr/bin/env bash
set -euo pipefail

# 从 CC Switch 配置的 Codex 自定义提供商读取本机模型信息。不会打印或落盘 API Token。
codex_config_path="${CODEX_CONFIG_PATH:-$HOME/.codex/config.toml}"
local_env_path="${LOCAL_ENV_FILE:-.env.local}"

if [[ ! -f "$codex_config_path" ]]; then
  echo "Codex 配置不存在：$codex_config_path" >&2
  exit 1
fi
if [[ ! -f "$local_env_path" ]]; then
  echo "本机私密配置不存在：$local_env_path；请从 .env.local.example 创建。" >&2
  exit 1
fi

read_provider_value() {
  local key="$1"
  awk -F= -v wanted="$key" '
    /^[[:space:]]*\[model_providers\.custom\][[:space:]]*$/ { in_provider=1; next }
    in_provider && /^[[:space:]]*\[/ { exit }
    in_provider {
      current=$1
      gsub(/^[[:space:]]+|[[:space:]]+$/, "", current)
      if (current == wanted) {
        value=$2
        sub(/^[[:space:]]+/, "", value)
        sub(/[[:space:]]+$/, "", value)
        gsub(/^"|"$/, "", value)
        print value
        exit
      }
    }
  ' "$codex_config_path"
}

export LLM_API_KEY="$(read_provider_value experimental_bearer_token)"
export LLM_BASE_URL="$(read_provider_value base_url)"
export LLM_MODEL="$(awk -F= '
  /^[[:space:]]*model[[:space:]]*=/ {
    value=$2
    sub(/^[[:space:]]+/, "", value)
    sub(/[[:space:]]+$/, "", value)
    gsub(/^"|"$/, "", value)
    print value
    exit
  }
' "$codex_config_path")"

for variable in LLM_API_KEY LLM_BASE_URL LLM_MODEL; do
  if [[ -z "${!variable}" ]]; then
    echo "无法从 Codex 配置读取 $variable" >&2
    exit 1
  fi
done

# Codex / CC Switch 常在宿主机的 127.0.0.1 上监听。对容器而言该地址是
# 容器自身，不能访问宿主机代理；Docker Desktop 和 Docker 的 host-gateway
# 别名都提供 host.docker.internal 作为稳定入口。外部提供商地址保持不变。
if [[ "$LLM_BASE_URL" =~ ^https?://(127\.0\.0\.1|localhost)(:|/) ]]; then
  LLM_BASE_URL="${LLM_BASE_URL/${BASH_REMATCH[1]}/host.docker.internal}"
fi
export LLM_BASE_URL

exec docker compose --env-file "$local_env_path" "$@"
