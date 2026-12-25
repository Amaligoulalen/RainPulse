param([switch]$SelfTest, [switch]$Build)
$ErrorActionPreference = 'Stop'
function Invoke-DeltaDocker {
    & docker @args
    if ($LASTEXITCODE -ne 0) { throw "Docker failed during $($args[0])" }
}
Push-Location $PSScriptRoot/..
try {
    if ($Build) {
        Invoke-DeltaDocker compose -f compose.phase2.yml build spark

    }
    if (!$SelfTest) {
        $file = 'data/regions.geojson'
        if (!(Test-Path $file)) {
            Invoke-WebRequest 'https://www.geoboundaries.org/data/snapshots/1c423398df24ddf6e730b116567d2181c9782778d0459c3f3b76ca2f9f12b6bc/gbOpen/MAR/ADM1/geoBoundaries-MAR-ADM1.geojson' -OutFile $file
        }
        $python = (Resolve-Path .venv/analysis/Scripts/python.exe).Path
        $root = New-Item -ItemType Directory -Force "data/phase3"
        Copy-Item $file "$root/regions.geojson" -Force
        $snapshot = New-Item -ItemType Directory "$root/bronze-$([guid]::NewGuid())"
        $transfer = Invoke-DeltaDocker create -v rainpulse-pilot-lake:/lake alpine:3.22 true
        try {
            Invoke-DeltaDocker cp "${transfer}:/lake/bronze/." $snapshot.FullName
            Push-Location $root
            try {
                & $python ../../infrastructure/phase3/quality.py $snapshot.FullName
                if ($LASTEXITCODE -ne 0) { throw 'Validation failed' }
            } finally { Pop-Location }
            Invoke-DeltaDocker cp "$root/gold" "${transfer}:/lake/"
        } finally { Invoke-DeltaDocker rm $transfer | Out-Null }
    }
    $mode = @()
    if ($SelfTest) { $mode = @('--self-test') }
    $spark = Invoke-DeltaDocker create --memory 625m -v rainpulse-pilot-lake:/lake --entrypoint /opt/spark/bin/spark-submit rainpulse-pilot-spark --master 'local[1]' --driver-memory 480m --driver-java-options '-XX:+UseSerialGC -XX:ActiveProcessorCount=1 -XX:TieredStopAtLevel=1' /opt/rainpulse/cube.py @mode
    try {
        Invoke-DeltaDocker cp infrastructure/phase3/cube.py "${spark}:/opt/rainpulse/cube.py"
        Invoke-DeltaDocker start -a $spark
        if ((Invoke-DeltaDocker wait $spark) -ne '0') { throw 'Cube generation failed' }
        if (!$SelfTest) {
            # Publish a complete snapshot, never merge independent Delta histories.
            $version = [guid]::NewGuid()
            $fresh = New-Item -ItemType Directory "$root/cube-$version"
            Invoke-DeltaDocker cp "${spark}:/lake/gold/." $fresh.FullName
            if (!(Test-Path "$fresh/precipitation_daily/_delta_log")) {
                throw 'Daily Delta export is missing'
            }
            $target = Join-Path $root.FullName 'cube-output'
            $backup = Join-Path $root.FullName "previous-cube-$version"
            if (Test-Path $target) { Rename-Item -LiteralPath $target -NewName "previous-cube-$version" }
            try { Rename-Item -LiteralPath $fresh.FullName -NewName 'cube-output' }
            catch {
                if (Test-Path $backup) { Rename-Item -LiteralPath $backup -NewName 'cube-output' }
                throw
            }
        }
    } finally { Invoke-DeltaDocker rm $spark | Out-Null }
} finally { Pop-Location }
