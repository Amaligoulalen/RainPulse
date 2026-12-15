param(
    [ValidateSet('check', 'test', 'discover', 'coverage', 'fetch', 'sample', 'export')]
    [string]$Action = 'test',
    [switch]$Build
)
$ErrorActionPreference = 'Stop'
Push-Location -LiteralPath (Split-Path -Parent $PSScriptRoot)
try {
    function Invoke-RainPulseDocker {
        & docker @args
        if ($LASTEXITCODE -ne 0) { throw "Docker failed with exit code $LASTEXITCODE" }
    }
    $context = Invoke-RainPulseDocker context show
    if ($context -eq 'local-linux' -and (Get-Command docker-start.cmd -ErrorAction SilentlyContinue)) {
        & docker-start.cmd
        if ($LASTEXITCODE -ne 0) { throw 'Docker VM startup failed' }
    }
    $endpoint = Invoke-RainPulseDocker context inspect $context --format '{{.Endpoints.docker.Host}}'
    $compose = @('compose', '-f', 'docker-compose.yml')
    $remote = $endpoint.StartsWith('ssh://')
    if ($remote) {
        $compose += @('-f', 'compose.vm.yml')
        Invoke-RainPulseDocker volume create rainpulse-observations | Out-Null
    }
    Invoke-RainPulseDocker @compose config --quiet
    if ($Action -eq 'check') {
        Invoke-RainPulseDocker info --format 'Docker {{.ServerVersion}} / {{.MemTotal}} bytes'
        Invoke-RainPulseDocker @compose config --images
        return
    }
    if ($Build -or $Action -eq 'test') { Invoke-RainPulseDocker @compose build rainpulse }
    if ($Action -eq 'export') {
        if (!$remote) { Write-Output 'Local data is already in data/'; return }
        $destination = New-Item -ItemType Directory -Path "data/export-$(Get-Date -Format yyyyMMdd-HHmmss)"
        $id = Invoke-RainPulseDocker create --network none -v rainpulse-observations:/app/data:ro rainpulse:dev
        try { Invoke-RainPulseDocker cp "${id}:/app/data/." $destination.FullName }
        finally { Invoke-RainPulseDocker rm $id | Out-Null }
        Write-Output $destination.FullName
        return
    }
    $command = @(switch ($Action) {
        'sample' { 'python', '-m', 'src.extraction.smoke' }
        'discover' { 'python', '-m', 'src.extraction', 'discover' }
        'coverage' { 'python', '-m', 'src.extraction', 'coverage' }
        'fetch' { 'python', '-m', 'src.extraction', 'fetch' }
    })
    Invoke-RainPulseDocker @compose run --rm --pull never rainpulse @command
} finally {
    Pop-Location
}
