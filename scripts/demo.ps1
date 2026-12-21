param(
    [string]$AdminKey = 'infermesh-admin-key',
    [string]$ApiKey = 'infermesh-local-key',
    [string]$ModelId = 'qwen-7b',
    [int]$Replicas = 2
)

$ErrorActionPreference = 'Stop'
$cp = 'http://127.0.0.1:18081'
$gw = 'http://127.0.0.1:18080'
$headers = @{ 'X-Admin-Key' = $AdminKey }

# 1. Register the model (ignore 409 if it already exists).
try {
    Invoke-RestMethod -Method Post -Uri "$cp/admin/models" -Headers $headers -ContentType 'application/json' `
        -Body (@{ modelId = $ModelId; modelName = 'Qwen 7B'; description = 'InferMesh demo model'; version = 'v1'; maxModelLen = 8192 } | ConvertTo-Json) | Out-Null
    Write-Host "Registered model $ModelId"
} catch {
    Write-Host "Model $ModelId already registered (or exists)"
}

# 2. Deploy / update replicas.
$deployBody = @{ replicas = $Replicas; autoscalingEnabled = $true; minReplicas = 1; maxReplicas = 4 } | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri "$cp/admin/models/$ModelId/deploy" -Headers $headers -ContentType 'application/json' -Body $deployBody | Out-Null
Write-Host "Requested deployment with $Replicas replica(s); waiting for workers to become READY..."

$deadline = (Get-Date).AddSeconds(60)
$ready = $false
while ((Get-Date) -lt $deadline) {
    $detail = Invoke-RestMethod -Method Get -Uri "$cp/admin/models/$ModelId" -Headers $headers
    $dep = $detail.deployment
    if ($dep -and $dep.readyReplicas -ge $dep.desiredReplicas -and $dep.desiredReplicas -gt 0) {
        $ready = $true
        break
    }
    Start-Sleep -Milliseconds 800
}
if (-not $ready) { Write-Host 'Timed out waiting for workers' -ForegroundColor Red; exit 1 }

$workers = Invoke-RestMethod -Method Get -Uri "$cp/admin/models/$ModelId/workers" -Headers $headers
Write-Host "Workers: $((($workers | ForEach-Object { "$($_.workerId)=$($_.state)@$($_.endpoint)" }) -join ', '))"

# Wait for the gateway registry refresh to pick them up.
Start-Sleep -Seconds 3

# 3. Send a real streaming request through the gateway.
Write-Host ''
Write-Host '--- POST /v1/chat/completions (stream=true) ---' -ForegroundColor Cyan
$payload = @{
    model = $ModelId
    stream = $true
    max_tokens = 24
    messages = @(@{ role = 'user'; content = '用一句话介绍一下 InferMesh 分布式推理平台' })
} | ConvertTo-Json -Depth 5
& curl.exe -s -N -i -X POST "$gw/v1/chat/completions" `
    -H 'Content-Type: application/json' `
    -H "Authorization: Bearer $ApiKey" `
    -d $payload

Write-Host ''
Write-Host ''
Write-Host "Dashboard: http://localhost:18081  (admin key: $AdminKey)"
Write-Host "Gateway  : http://localhost:18080  (API key: $ApiKey)"
