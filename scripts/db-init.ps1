$ErrorActionPreference = "Stop"

$repoRoot = Split-Path -Parent $PSScriptRoot
Push-Location $repoRoot
try {
    docker compose --env-file .env.local up -d --wait mysql
    if ($LASTEXITCODE -ne 0) { throw "MySQL startup failed" }
    docker compose --env-file .env.local build app
    if ($LASTEXITCODE -ne 0) { throw "Migration command build failed" }
    docker compose --env-file .env.local run --rm --no-deps app -config config/config-docker.yaml -migrate-only
    if ($LASTEXITCODE -ne 0) { throw "Database migration failed" }
} finally {
    Pop-Location
}
