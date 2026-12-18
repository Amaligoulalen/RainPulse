param([string]$Python = ".venv/analysis/Scripts/python.exe",
      [string]$TrackingPython = ".venv/ml/Scripts/python.exe",
      [switch]$SkipTracking)
$ErrorActionPreference = 'Stop'
function Invoke-MLDocker {
    & docker @args
    if ($LASTEXITCODE -ne 0) { throw "Docker failed during $($args[0])" }
}
Push-Location "$PSScriptRoot/.."
try {
    & $Python -m src.ml.daily
    if ($LASTEXITCODE) { throw 'Daily preparation failed' }
    $id = Invoke-MLDocker create --memory 680m -v rainpulse-pilot-lake:/lake --entrypoint /opt/spark/bin/spark-submit rainpulse-pilot-spark --master 'local[1]' --driver-memory 480m --driver-java-options '-XX:+UseSerialGC -XX:ActiveProcessorCount=1 -XX:TieredStopAtLevel=1' /opt/rainpulse/train.py
    try {
        Invoke-MLDocker cp src/ml/train.py "${id}:/opt/rainpulse/train.py"
        Invoke-MLDocker cp data/ml/daily.parquet "${id}:/tmp/daily.parquet"
        Invoke-MLDocker start -a $id
        if ((Invoke-MLDocker wait $id) -ne '0') { throw 'Training failed' }
        $out = New-Item -ItemType Directory -Path "data/ml/run-$id"
        Invoke-MLDocker cp "${id}:/tmp/results/." $out.FullName
        Copy-Item data/ml/manifest.json $out.FullName
    } finally { Invoke-MLDocker rm $id | Out-Null }
    Write-Host "Output in $out"
    & $Python -m src.ml.evaluate $out.FullName
    if ($LASTEXITCODE) { throw 'Evaluation failed' }
    if (!$SkipTracking) {
        & $TrackingPython -m src.ml.track $out.FullName
        if ($LASTEXITCODE) { throw 'Tracking failed' }
    }
} finally { Pop-Location }
