param(
    [switch]$NoE2E
)

$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$java = (Get-Command java -ErrorAction Stop).Source
$env:JAVA_HOME = Split-Path (Split-Path $java -Parent) -Parent
$mvn = (Get-Command mvn.cmd -ErrorAction SilentlyContinue).Source
if (-not $mvn) { $mvn = (Get-Command mvn -ErrorAction Stop).Source }

Push-Location $root
try {
    & $mvn test
    if ($LASTEXITCODE -ne 0) { throw "Unit tests failed" }
    if (-not $NoE2E) {
        python (Join-Path $PSScriptRoot 'verify_platform.py')
        if ($LASTEXITCODE -ne 0) { throw "End-to-end verification failed" }
    }
} finally {
    Pop-Location
}
