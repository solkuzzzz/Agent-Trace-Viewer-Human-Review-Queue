param(
    [switch]$Race,
    [string]$DatabaseUrl = $env:TEST_DATABASE_URL
)

$ErrorActionPreference = 'Stop'
$savedPath = $env:PATH
$savedCompiler = $env:CC
$savedCgo = $env:CGO_ENABLED
$savedDatabase = $env:TEST_DATABASE_URL

Push-Location (Join-Path $PSScriptRoot 'backend')
try {
    if ($Race) {
        $compilerDirectory = Join-Path $PSScriptRoot '.tools/w64devkit/bin'
        if (Test-Path -LiteralPath (Join-Path $compilerDirectory 'gcc.exe')) {
            $env:PATH = $compilerDirectory + ';' + $env:PATH
            $env:CC = 'gcc.exe'
        }
        $env:CGO_ENABLED = '1'
    }
    if ($DatabaseUrl) {
        $env:TEST_DATABASE_URL = $DatabaseUrl
    }
    $unformatted = @(gofmt -l parser service)
    if ($LASTEXITCODE -ne 0) { throw 'gofmt failed' }
    if ($unformatted.Count -gt 0) { throw ('Unformatted files: ' + ($unformatted -join ', ')) }
    go vet ./...
    if ($LASTEXITCODE -ne 0) { throw 'go vet failed' }
    if ($Race) {
        go test -race -count=1 -cover -timeout 120s ./...
    } else {
        go test -count=1 -cover -timeout 120s ./...
    }
    if ($LASTEXITCODE -ne 0) { throw 'go test failed' }
    go build ./...
    if ($LASTEXITCODE -ne 0) { throw 'go build failed' }
} finally {
    $env:PATH = $savedPath
    $env:CC = $savedCompiler
    $env:CGO_ENABLED = $savedCgo
    $env:TEST_DATABASE_URL = $savedDatabase
    Pop-Location
}
