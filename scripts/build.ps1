param(
    [switch]$SkipTests
)

$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$java = (Get-Command java -ErrorAction Stop).Source
$env:JAVA_HOME = Split-Path (Split-Path $java -Parent) -Parent
$mvn = (Get-Command mvn.cmd -ErrorAction SilentlyContinue).Source
if (-not $mvn) { $mvn = (Get-Command mvn -ErrorAction Stop).Source }

$mvnArgs = @('package')
if ($SkipTests) { $mvnArgs += '-DskipTests' }

Write-Host "JAVA_HOME=$env:JAVA_HOME"
Write-Host "Building InferMesh modules..."
Push-Location $root
try {
    & $mvn @mvnArgs
    if ($LASTEXITCODE -ne 0) { throw "Maven build failed with exit code $LASTEXITCODE" }
} finally {
    Pop-Location
}
Write-Host "Build complete."
