<#
.SYNOPSIS
    Server Center one-click cross-platform static build script (Windows 11 PowerShell).
.DESCRIPTION
    1. Builds the Vue 3 + TypeScript Web Console into center/ui/dist (embedded via go:embed).
    2. Optionally runs full Go tests (-RunTests).
    3. Statically compiles server-center and server-agent with CGO_ENABLED=0 for Linux amd64,
       Linux arm64 (optional -IncludeArm64), and Windows amd64, generating SHA256 checksums.
#>
[CmdletBinding()]
param(
    [string]$Version = "",
    [switch]$SkipWeb,
    [switch]$RunLint,
    [switch]$RunTests,
    [switch]$IncludeArm64
)

$ErrorActionPreference = "Stop"
$RootDir = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $RootDir

if (-not $Version) {
    $Version = "v1.0.0"
    try {
        $tag = git describe --tags --always --dirty 2>$null
        if ($LASTEXITCODE -eq 0 -and $tag) { $Version = $tag.Trim() }
    } catch {}
}

$BuildTime = (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")
$GitCommit = "local"
try {
    $rev = git rev-parse --short HEAD 2>$null
    if ($LASTEXITCODE -eq 0 -and $rev) { $GitCommit = $rev.Trim() }
} catch {}

$LdFlags = "-s -w -X server-center/pkg/version.Version=$Version -X server-center/pkg/version.GitCommit=$GitCommit -X server-center/pkg/version.BuildTime=$BuildTime"

if ($RunLint) {
    Write-Host "==> [0/4] Running Web & Go linters..." -ForegroundColor Cyan
    pnpm run lint
    if ($LASTEXITCODE -ne 0) { throw "pnpm run lint failed" }
}

if (-not $SkipWeb) {
    Write-Host "==> [1/4] Building Web Console (web -> center/ui/dist)..." -ForegroundColor Cyan
    if (-not (Test-Path "node_modules")) {
        pnpm install --frozen-lockfile
        if ($LASTEXITCODE -ne 0) { throw "pnpm install failed" }
    }
    pnpm --dir web run build
    if ($LASTEXITCODE -ne 0) { throw "pnpm build failed" }
}

if ($RunTests) {
    Write-Host "==> [2/4] Running Go unit & integration tests..." -ForegroundColor Cyan
    go test -count=1 ./...
    if ($LASTEXITCODE -ne 0) { throw "go test failed" }
}

$DistDir = Join-Path $RootDir "dist"
New-Item -ItemType Directory -Force -Path $DistDir | Out-Null

function Build-Target {
    param([string]$TargetOS, [string]$TargetArch, [string]$Ext)
    Write-Host "==> Building $TargetOS/$TargetArch (CGO_ENABLED=0)..." -ForegroundColor Green
    $env:CGO_ENABLED = "0"
    $env:GOOS = $TargetOS
    $env:GOARCH = $TargetArch

    $centerOut = Join-Path $DistDir "server-center-$TargetOS-$TargetArch$Ext"
    $agentOut  = Join-Path $DistDir "server-agent-$TargetOS-$TargetArch$Ext"

    go build -trimpath -ldflags="$LdFlags" -o $centerOut ./center/cmd/center
    if ($LASTEXITCODE -ne 0) { throw "build center $TargetOS/$TargetArch failed" }

    go build -trimpath -ldflags="$LdFlags" -o $agentOut ./agent/cmd/agent
    if ($LASTEXITCODE -ne 0) { throw "build agent $TargetOS/$TargetArch failed" }

    foreach ($bin in @($centerOut, $agentOut)) {
        $hash = (Get-FileHash -Path $bin -Algorithm SHA256).Hash.ToLower()
        $name = Split-Path -Leaf $bin
        "$hash  $name" | Out-File -FilePath "$bin.sha256" -Encoding ascii -NoNewline
    }
}

Write-Host "==> [3/4] Compiling static single-file binaries..." -ForegroundColor Cyan
Build-Target -TargetOS "linux"   -TargetArch "amd64" -Ext ""
Build-Target -TargetOS "windows" -TargetArch "amd64" -Ext ".exe"
if ($IncludeArm64) {
    Build-Target -TargetOS "linux" -TargetArch "arm64" -Ext ""
}

Write-Host "==> [4/4] Build artifacts ready in $DistDir" -ForegroundColor Cyan
Get-ChildItem -Path $DistDir -Filter "server-*" | Sort-Object Name | Format-Table Name, Length, LastWriteTime -AutoSize
