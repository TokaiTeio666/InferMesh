param(
    [switch]$AppsOnly,
    [switch]$Containers,
    [switch]$Vllm
)

$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot

$procs = Get-CimInstance Win32_Process -Filter "Name='java.exe'" | Where-Object {
    $_.CommandLine -and
    $_.CommandLine -match 'infermesh-(control-plane|gateway|mock-worker)' -and
    $_.CommandLine -match 'InferMesh'
}

foreach ($p in $procs) {
    Write-Host "Stopping Java process $($p.ProcessId): $($p.CommandLine.Substring(0, [Math]::Min(120, $p.CommandLine.Length)))"
    Stop-Process -Id $p.ProcessId -Force -ErrorAction SilentlyContinue
}

if (-not $AppsOnly) {
    if (-not $Containers -and -not $Vllm) { $Containers = $true }
    if ($Containers) {
        foreach ($name in @('infermesh-redis', 'infermesh-postgres')) {
            $exists = docker ps -a --format '{{.Names}}' | Select-String -SimpleMatch $name
            if ($exists) {
                Write-Host "Removing container $name ..."
                docker rm -f $name | Out-Null
            }
        }
    }
}

if ($Vllm) {
    foreach ($name in @('infermesh-vllm', 'infermesh-vllm-2')) {
        $exists = docker ps -a --format '{{.Names}}' | Select-String -SimpleMatch $name
        if ($exists) {
            Write-Host "Removing container $name ..."
            docker rm -f $name | Out-Null
        }
    }
}

if (Test-Path (Join-Path $root '.run')) {
    Remove-Item -Force (Join-Path $root '.run\*.pid') -ErrorAction SilentlyContinue
}

Write-Host 'Stopped.'
