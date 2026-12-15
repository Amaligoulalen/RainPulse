param(
    [string]$Selection = 'data/samples/926d925109f3',
    [string]$Config = 'configs/week.toml',
    [string]$Python = '.venv/Scripts/python.exe',
    [switch]$Build
)
$ErrorActionPreference = 'Stop'
function Invoke-PilotCompose {
    & docker compose -f compose.phase2.yml @args
    if ($LASTEXITCODE -ne 0) { throw "Compose step failed: $args" }
}
function Invoke-PilotDocker {
    & docker @args
    if ($LASTEXITCODE -ne 0) { throw "Docker step failed: $args" }
}
Push-Location $PSScriptRoot/..
try {
    $reports = & $Python -m src.extraction.audit $Selection --config $Config
    if ($LASTEXITCODE -ne 0) { throw 'Check daily coverage before running the pilot' }
    $expected = ($reports | ConvertFrom-Json | Measure-Object -Property rows -Sum).Sum
    if ($Build) { Invoke-PilotCompose build connect spark }
    Invoke-PilotCompose --profile events up -d
    & $Python -m src.replay $Selection --config $Config
    if ($LASTEXITCODE -ne 0) { throw 'Replay failed' }
    $ready = $false
    for ($i = 0; $i -lt 20; $i++) {
        Start-Sleep -Seconds 4
        $offset = & docker compose -f compose.phase2.yml exec -T -e KAFKA_HEAP_OPTS=-Xmx64m broker /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server broker:9092 --topic rainpulse.imerg
        if ($LASTEXITCODE -eq 0 -and $offset -contains "rainpulse.imerg:0:$expected") {
            $ready = $true
            break
        }
    }
    if (!$ready) { throw "Kafka did not reach the expected $expected records" }
    Invoke-PilotCompose stop connect
    $id = Invoke-PilotDocker create -v rainpulse-pilot-lake:/lake alpine:3.22 true
    try {
        foreach ($report in ($reports | ConvertFrom-Json)) {
            $folder = Resolve-Path "$Selection/date=$($report.date)"
            Invoke-PilotDocker cp "$($folder.Path)/." "${id}:/lake/input"
        }
    } finally { Invoke-PilotDocker rm $id | Out-Null }
    Invoke-PilotCompose run --rm spark stream
    Invoke-PilotCompose stop broker
    Invoke-PilotCompose run --rm spark batch
    Invoke-PilotCompose run --rm spark verify
} finally {
    Pop-Location
}
