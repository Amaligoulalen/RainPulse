param([ValidateSet('init','start','local','verify','preview','publish','business','prometheus','monitoring','sample','watch','orchestration','run','stop','status')][string]$Action='status')
$ErrorActionPreference='Stop'
Push-Location "$PSScriptRoot/.."
try {
    $cfg='data/phase5/.env'
    if ($Action -eq 'init' -and !(Test-Path $cfg)) {
        New-Item -Force -ItemType Directory data/phase5 | Out-Null
        $rng=[Security.Cryptography.RandomNumberGenerator]::Create()
        $keys=foreach ($key in 'RP_DB_PASSWORD','RP_READER','RP_ADMIN','RP_SECRET') {
            $bytes=New-Object byte[] 32
            $rng.GetBytes($bytes)
            "$key=" + [BitConverter]::ToString($bytes).Replace('-','')
        }
        $keys | Set-Content -Encoding ascii $cfg
        $rng.Dispose()
    }
    function Invoke-Services {
        & docker compose --env-file $cfg -f compose.phase5.yml @args
        if ($LASTEXITCODE) { throw "Compose failed during $($args[0])" }
    }
    function Invoke-PhaseFive {
        & .venv/analysis/Scripts/python.exe infrastructure/phase5/pilot.py @args
        if ($LASTEXITCODE) { throw "Phase 5 failed during $($args[0])" }
    }
    $collectorFile='data/phase5/collector.pid'
    function Get-PilotCollector {
        if (Test-Path $collectorFile) {
            $collectorId = [int](Get-Content $collectorFile -Raw)
            Get-CimInstance Win32_Process -Filter "ProcessId=$collectorId" |
                Where-Object { $_.Name -eq 'python.exe' -and $_.CommandLine -like "*$PWD*infrastructure*phase5*pilot.py*watch*" }
        }
    }
    switch ($Action) {
        start {
            if ((docker context show) -eq 'local-linux' -and (Get-Command docker-start.cmd -ErrorAction SilentlyContinue)) {
                docker-start.cmd
                if ($LASTEXITCODE) { throw 'VM startup failed' }
            }
            & "$PSScriptRoot/phase5-postgres.ps1" publish
            Invoke-PhaseFive preview
            Invoke-Services up -d --wait db
            Invoke-PhaseFive publish
            Invoke-PhaseFive monitoring
            if (!(Get-PilotCollector)) {
                $collector = Start-Process -FilePath "$PWD/.venv/analysis/Scripts/python.exe" -WindowStyle Hidden -PassThru -ArgumentList @(
                    ('"{0}/infrastructure/phase5/pilot.py"' -f $PWD),'watch'
                ) -RedirectStandardOutput "$PWD/data/phase5/collector.log" -RedirectStandardError "$PWD/data/phase5/collector.err"
                $collector.Id | Set-Content $collectorFile
            }
            & .venv/analysis/Scripts/python.exe infrastructure/phase5/services.py
            if ($LASTEXITCODE) { throw 'Monitoring service verification failed' }
        }
        init { Invoke-Services --profile '*' config --quiet }
        preview { Invoke-PhaseFive preview }
        local { Invoke-PhaseFive local }
        verify {
            & .venv/analysis/Scripts/python.exe infrastructure/phase5/verify.py
            if ($LASTEXITCODE) { throw 'Local verification failed' }
        }
        prometheus { Invoke-PhaseFive prometheus }
        publish {
            Invoke-Services up -d --wait db
            Invoke-PhaseFive publish
        }
        business {
            Invoke-Services up -d --wait --wait-timeout 900 superset
            Invoke-PhaseFive dashboard
        }
        monitoring { Invoke-PhaseFive monitoring }
        sample { Invoke-PhaseFive sample }
        watch { Invoke-PhaseFive watch }
        orchestration { Invoke-PhaseFive orchestration }
        run { Invoke-PhaseFive run }
        stop {
            $collector = Get-PilotCollector
            if ($collector) {
                Get-CimInstance Win32_Process -Filter "ParentProcessId=$($collector.ProcessId)" |
                    Where-Object { $_.Name -eq 'python.exe' -and $_.CommandLine -like "*$PWD*infrastructure*phase5*pilot.py*watch*" } |
                    ForEach-Object { Stop-Process -Id $_.ProcessId }
                if (Get-PilotCollector) { Stop-Process -Id $collector.ProcessId }
            }
            Invoke-Services --profile '*' stop
        }
        status { Invoke-Services --profile '*' ps }
    }
} finally { Pop-Location }
