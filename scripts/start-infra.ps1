param()

$ErrorActionPreference = 'Stop'

function Ensure-Container {
    param(
        [string]$Name,
        [string]$RunArguments,
        [scriptblock]$ReadyCheck,
        [string]$Description
    )
    $exists = docker ps -a --format '{{.Names}}' | Select-String -SimpleMatch $Name
    if ($exists) {
        $running = docker ps --format '{{.Names}}' | Select-String -SimpleMatch $Name
        if (-not $running) {
            Write-Host "Starting existing $Description container '$Name'..."
            docker start $Name | Out-Null
        } else {
            Write-Host "$Description container '$Name' is already running."
        }
    } else {
        Write-Host "Creating $Description container '$Name'..."
        $run = "docker run -d --name $Name $RunArguments"
        Invoke-Expression $run | Out-Null
    }
    for ($i = 0; $i -lt 40; $i++) {
        if (& $ReadyCheck) { return }
        Start-Sleep -Milliseconds 500
    }
    throw "$Description container '$Name' did not become ready in time."
}

Ensure-Container -Name 'infermesh-redis' -Description 'Redis' `
    -RunArguments '-p 16380:6379 redis:7.2' `
    -ReadyCheck { (docker exec infermesh-redis redis-cli ping 2>$null) -match 'PONG' }

Ensure-Container -Name 'infermesh-postgres' -Description 'PostgreSQL' `
    -RunArguments '-e POSTGRES_USER=infermesh -e POSTGRES_PASSWORD=infermesh -e POSTGRES_DB=infermesh -p 15432:5432 postgres:16.4' `
    -ReadyCheck { (docker exec infermesh-postgres pg_isready -U infermesh 2>&1) -match 'accepting' }

Write-Host "Infrastructure ready: Redis 127.0.0.1:16380, PostgreSQL 127.0.0.1:15432"
