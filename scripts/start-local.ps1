param(
    [switch]$Build,
    [switch]$SkipInfra,
    [switch]$Restart
)

$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root

$java = (Get-Command java -ErrorAction Stop).Source
$env:JAVA_HOME = Split-Path (Split-Path $java -Parent) -Parent

$runDir = Join-Path $root '.run'
New-Item -ItemType Directory -Force $runDir | Out-Null

$workerJar = Join-Path $root 'infermesh-mock-worker\target\infermesh-mock-worker-0.1.0-SNAPSHOT.jar'
$cpJar = Join-Path $root 'infermesh-control-plane\target\infermesh-control-plane-0.1.0-SNAPSHOT.jar'
$gwJar = Join-Path $root 'infermesh-gateway\target\infermesh-gateway-0.1.0-SNAPSHOT.jar'

if ($Build -or -not (Test-Path $workerJar) -or -not (Test-Path $cpJar) -or -not (Test-Path $gwJar)) {
    & (Join-Path $PSScriptRoot 'build.ps1') -SkipTests
}

if ($Restart) {
    & (Join-Path $PSScriptRoot 'stop-local.ps1') -AppsOnly
    Start-Sleep -Milliseconds 500
}

if (-not $SkipInfra) {
    & (Join-Path $PSScriptRoot 'start-infra.ps1')
}

function Test-Health([string]$url) {
    try {
        $r = Invoke-WebRequest -Uri $url -TimeoutSec 2 -UseBasicParsing -ErrorAction Stop
        return $r.StatusCode -eq 200
    } catch {
        return $false
    }
}

function Wait-Health([string]$url, [int]$seconds, [string]$label) {
    for ($i = 0; $i -lt $seconds * 2; $i++) {
        if (Test-Health $url) { return $true }
        Start-Sleep -Milliseconds 500
    }
    Write-Host "$label did not become healthy at $url" -ForegroundColor Red
    return $false
}

if (-not (Test-Health 'http://127.0.0.1:18081/actuator/health')) {
    Write-Host 'Starting infermesh-control-plane on :18081 ...'
    $cpOut = Join-Path $runDir 'control-plane.log'
    $cpErr = Join-Path $runDir 'control-plane.err.log'
    $cp = Start-Process -FilePath $java `
        -ArgumentList '-jar', $cpJar `
        -WorkingDirectory $root `
        -RedirectStandardOutput $cpOut -RedirectStandardError $cpErr `
        -PassThru -WindowStyle Hidden
    Set-Content -Path (Join-Path $runDir 'control-plane.pid') -Value $cp.Id
    if (-not (Wait-Health 'http://127.0.0.1:18081/actuator/health' 60 'control-plane')) {
        Get-Content $cpOut -Tail 30 -ErrorAction SilentlyContinue
        exit 1
    }
} else {
    Write-Host 'infermesh-control-plane is already running on :18081.'
}

if (-not (Test-Health 'http://127.0.0.1:18080/actuator/health')) {
    Write-Host 'Starting infermesh-gateway on :18080 ...'
    $gwOut = Join-Path $runDir 'gateway.log'
    $gwErr = Join-Path $runDir 'gateway.err.log'
    $gw = Start-Process -FilePath $java `
        -ArgumentList '-jar', $gwJar `
        -WorkingDirectory $root `
        -RedirectStandardOutput $gwOut -RedirectStandardError $gwErr `
        -PassThru -WindowStyle Hidden
    Set-Content -Path (Join-Path $runDir 'gateway.pid') -Value $gw.Id
    if (-not (Wait-Health 'http://127.0.0.1:18080/actuator/health' 40 'gateway')) {
        Get-Content $gwOut -Tail 30 -ErrorAction SilentlyContinue
        exit 1
    }
} else {
    Write-Host 'infermesh-gateway is already running on :18080.'
}

Write-Host ''
Write-Host 'InferMesh is running.' -ForegroundColor Green
Write-Host '  Gateway      : http://localhost:18080  (OpenAI-compatible /v1/chat/completions)'
Write-Host '  Control plane: http://localhost:18081  (dashboard at /)'
Write-Host '  Admin key    : infermesh-admin-key'
Write-Host '  API key      : infermesh-local-key'
Write-Host '  Logs         : .run/ and logs/workers/'
