param()

$ErrorActionPreference = 'Stop'
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    throw 'Install and start Docker Desktop before running the backend demo.'
}

$projectRoot = Split-Path -Parent $PSScriptRoot
Push-Location -LiteralPath $projectRoot
try {
    docker compose up -d --build --wait --wait-timeout 180 backend
    if ($LASTEXITCODE -ne 0) { throw 'Backend startup failed. Check: docker compose logs backend postgres rabbitmq' }
    docker compose run --rm --no-deps --entrypoint /app/demo backend -api http://backend:8080
    if ($LASTEXITCODE -ne 0) { throw 'Demo failed. Check: docker compose logs backend' }
    Write-Host ''
    Write-Host 'Backend demo passed. Open http://localhost:8080/swagger/ in your browser.'
    Write-Host 'Services and database remain running. Stop without deleting data: docker compose stop'
} finally {
    Pop-Location
}
