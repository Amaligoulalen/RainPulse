param(
    [ValidateSet('publish','status','stop')][string]$Action='publish',
    [string]$Bin='E:\Program Files\PostgreSQL18\bin'
)
$ErrorActionPreference='Stop'
Push-Location "$PSScriptRoot/.."
$previous=@($env:PGPASSWORD,$env:RP_READER,$env:RP_PSQL)
try {
    $root=(Resolve-Path 'data/phase5').Path
    $dir="$root/native-pg"
    $env:RP_PSQL=(Resolve-Path "$Bin/psql.exe").Path
    $cfg=Get-Content "$root/.env" -Raw | ConvertFrom-StringData
    $env:PGPASSWORD=$cfg.RP_DB_PASSWORD
    $env:RP_READER=$cfg.RP_READER
    if (!$env:PGPASSWORD -or !$env:RP_READER) { throw 'Run phase5.ps1 init first' }
    function Invoke-PilotPg {
        param([string]$Name, [string[]]$Options)
        & "$Bin/$Name.exe" @Options
        if ($LASTEXITCODE) { throw "$Name failed" }
    }
    if ($Action -eq 'stop') {
        Invoke-PilotPg pg_ctl @('-D',$dir,'-w','stop')
        return
    }
    if ($Action -eq 'status') {
        Invoke-PilotPg pg_ctl @('-D',$dir,'status')
        return
    }
    if (!(Test-Path "$dir/PG_VERSION")) {
        $pw="$root/$([guid]::NewGuid()).tmp"
        try {
            $env:PGPASSWORD | Set-Content -Encoding ascii $pw
            Invoke-PilotPg initdb @('-D',$dir,'--username=postgres',"--pwfile=$pw",'-A','scram-sha-256','--locale=C','-E','UTF8')
        } finally {
            if (Test-Path $pw) { Remove-Item -LiteralPath $pw }
        }
    }
    & "$Bin/pg_ctl.exe" -D $dir status *> $null
    if ($LASTEXITCODE -ne 0) {
        $options = @('-D', ('"{0}"' -f $dir), '-l', ('"{0}/postgres.log"' -f $root),
                     '-o', '"-p 55439 -h 127.0.0.1"', '-w', 'start')
        $ctl = Start-Process -FilePath "$Bin/pg_ctl.exe" -ArgumentList $options -WindowStyle Hidden -PassThru
        $ctl.WaitForExit()
        if ($ctl.ExitCode) { throw "Startup failed. Check $root/postgres.log" }
    }
    $conn=@('-h','127.0.0.1','-p','55439','-U','postgres','-w')
    $db=Invoke-PilotPg psql ($conn + @('-X','-At','-d','postgres','-c',"SELECT datname FROM pg_database WHERE datname='rainpulse'"))
    if (!$db) { Invoke-PilotPg createdb ($conn + @('rainpulse')) }
    & .venv/analysis/Scripts/python.exe infrastructure/phase5/pilot.py native
    if ($LASTEXITCODE) { throw 'Publication failed' }
    & .venv/analysis/Scripts/python.exe infrastructure/phase5/pilot.py stage metadata
    if ($LASTEXITCODE) { throw 'Reporting failed' }
    $env:PGPASSWORD=$env:RP_READER
    Invoke-PilotPg psql @('-X','-w','-h','127.0.0.1','-p','55439','-d','rainpulse','-U','pulse_reader','-c','SELECT period,count(*) AS cells_periods,count(complete_mm) AS complete FROM pulse.periods GROUP BY period')
} finally {
    $env:PGPASSWORD,$env:RP_READER,$env:RP_PSQL=$previous
    Pop-Location
}
