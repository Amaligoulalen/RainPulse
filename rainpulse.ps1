param(
    [ValidateSet('start','run','dashboard','report','status','verify','stop','help')]
    [string]$Action = 'help',
    [switch]$Airflow,
    [switch]$NoOpen
)
$ErrorActionPreference = 'Stop'
Push-Location $PSScriptRoot
$phase = Join-Path $PSScriptRoot 'scripts/phase5.ps1'
$guard = $null
$locked = $false
$report = Join-Path $PSScriptRoot 'data/phase5/RainPulse.html'
$grafana = 'http://127.0.0.1:3000/d/rainpulse/rainpulse-7c-operations?from=now-15m&to=now&refresh=30s'
function Get-SupersetUrl {
    $path = 'data/phase5/superset-path.txt'
    if (Test-Path $path) {
        $suffix = (Get-Content $path -Raw).Trim()
        if ($suffix -match '^/superset/dashboard/[0-9]+/$') { return "http://127.0.0.1:8088$suffix" }
    }
    return 'http://127.0.0.1:8088/superset/dashboard/1/'
}
function Show-RainReport {
    if (!(Test-Path $report)) { throw 'No saved results. Run .\rainpulse.ps1 run first.' }
    if (Test-Path data/phase5/report.json) {
        $summary = Get-Content data/phase5/report.json -Raw | ConvertFrom-Json
        Write-Host "Casablanca | $($summary.manifest.start) to $($summary.manifest.end) | $($summary.rows) daily records"
        Write-Host "Bronze: $($summary.quality.bronze)  Silver: $($summary.quality.silver)  Gold: $($summary.quality.gold)"
    }
    Write-Host "Report   $report"
    if (!$NoOpen) { Start-Process -FilePath $report }
}
function Show-RainDashboards {
    $superset = Get-SupersetUrl
    Write-Host "Superset $superset"
    Write-Host "Grafana  $grafana"
    if (!$NoOpen) {
        Start-Process -FilePath $superset
        Start-Process -FilePath $grafana
    }
}
function Invoke-StreamCompose {
    & docker compose -f compose.phase2.yml --profile events --profile live @args
    if ($LASTEXITCODE) { throw "Kafka/Spark failed during $($args[0])" }
}
function Start-RainEngine {
    if ((docker context show) -eq 'local-linux' -and (Get-Command docker-start.cmd -ErrorAction SilentlyContinue)) {
        docker-start.cmd
        if ($LASTEXITCODE) { throw 'Docker VM startup failed.' }
        # Reuse only the existing pilot swap files on the small local VM.
        ssh local-docker-vm 'for f in /var/tmp/rainpulse-swap.??????; do [ -f $f ] && [ ! -L $f ] || continue; grep -Fq $f /proc/swaps || doas -n swapon $f || exit 1; done; free -m'
        if ($LASTEXITCODE) { throw 'Could not restore VM swap.' }
    }
    docker version --format 'Docker {{.Server.Version}}'
    if ($LASTEXITCODE) { throw 'Start Docker and retry.' }
    if (!(Test-Path data/phase5/.env)) { throw 'Missing local configuration. See docs/PHASE5.md before initializing a new database.' }
    & $phase init
}
function Invoke-RainPipeline {
    foreach ($python in '.venv/Scripts/python.exe','.venv/analysis/Scripts/python.exe','.venv/ml/Scripts/python.exe') {
        if (!(Test-Path $python)) { throw "Missing $python. Check the environment setup in README.md." }
    }
    Write-Host 'Stopping the continuous reader before using its checkpoint...'
    Invoke-StreamCompose stop continuous connect broker
    & $phase stop
    if ($Airflow) {
        & $phase orchestration
        & $phase run
    } else {
        & $phase local
    }
}
function Test-RainResults {
    & $phase verify
    & .venv/analysis/Scripts/python.exe infrastructure/phase5/services.py live
    if ($LASTEXITCODE) { throw 'Live verification failed. Check .\rainpulse.ps1 status and data/phase5/collector.err.' }
}
function Start-RainDashboards {
    Write-Host 'Publishing results and starting PostgreSQL, Prometheus and Grafana...'
    & $phase start
    Write-Host 'Starting Superset and checking its nine charts...'
    & $phase business
    Write-Host 'Starting Kafka and the continuous Spark reader...'
    Invoke-StreamCompose up -d --no-recreate --wait --wait-timeout 900 continuous
    & $phase sample
    Write-Host 'Waiting for live metrics and checking all 13 Grafana queries...'
    Test-RainResults
}
function Stop-RainServices {
    Invoke-StreamCompose stop continuous connect broker
    & $phase stop
    if (Test-Path 'data/phase5/native-pg/postmaster.pid') {
        & ./scripts/phase5-postgres.ps1 stop
    }
}
try {
    if ($Airflow -and $Action -ne 'run') { throw 'Use -Airflow with run only.' }
    switch ($Action) {
        help {
            Write-Host @'
RainPulse on Windows   .\rainpulse.ps1 <command>
  report     Open the saved HTML results without Docker
  start      Restore dashboards and streaming from the latest results
  run        Process the cached pilot, verify and open the results
  dashboard  Open HTML, Superset and Grafana after startup
  status     Show the last run and current containers
  verify     Check published data and monitoring
  stop       Stop RainPulse services and preserve data
Options: run -Airflow uses the scheduler. -NoOpen prints links only.
'@
        }
        report { Show-RainReport }
        dashboard { Show-RainReport; Show-RainDashboards }
        status {
            if (Test-Path data/phase5/state.json) { Get-Content data/phase5/state.json }
            & $phase status
            Invoke-StreamCompose ps
        }
        default {
            $guard = [Threading.Mutex]::new($false, 'Local\RainPulsePilot')
            try { $locked = $guard.WaitOne(0) } catch [Threading.AbandonedMutexException] { $locked = $true }
            if (!$locked) { throw 'Another RainPulse command is active. Wait for it to finish.' }
            Start-RainEngine
            if ($Action -eq 'stop') { Stop-RainServices; return }
            if ($Action -eq 'verify') { Test-RainResults; return }
            if ($Action -eq 'run') {
                Invoke-RainPipeline
                Show-RainReport
            }
            Start-RainDashboards
            Show-RainDashboards
        }
    }
} finally {
    if ($guard) {
        if ($locked) { $guard.ReleaseMutex() }
        $guard.Dispose()
    }
    Pop-Location
}
