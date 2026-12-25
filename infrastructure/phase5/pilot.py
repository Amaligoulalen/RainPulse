"""Host bridge for Docker Desktop or an SSH Docker context."""
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time
from uuid import uuid4

from monitor import fresh_progress, provision, render
from publish import latest, read, snapshot, transaction

OUT = Path("data/phase5")
HERE = Path("infrastructure/phase5")
COMPOSE = ["docker", "compose", "--env-file", str(OUT/".env"), "-f", "compose.phase5.yml", "--profile", "*"]


def command(*args, **kw):
    return subprocess.run(args, check=True, text=True, **kw)


def compose(*args, **kw):
    return command(*COMPOSE, *args, **kw)


def copy(service, src, dest):
    compose("cp", str(src), service+":"+dest)


def execute(service, *args, **kw):
    return compose("exec", "-T", service, *args, **kw)


def preview():
    daily, scores, _ = snapshot()
    template = (HERE/"preview.html").read_text(encoding="utf8")
    data = json.dumps([daily, scores], default=str, allow_nan=False).replace("<", "\\u003c")
    (OUT/"RainPulse.html").write_text(template.replace("__SNAPSHOT__", data), encoding="utf8")


def publish(local=False):
    daily, scores, manifest = snapshot()
    args = ["-X", "-v", "ON_ERROR_STOP=1", "-U", "postgres", "-d", "rainpulse"]
    if local:
        import os
        command(os.environ["RP_PSQL"], "-h", "127.0.0.1", "-p", "55439", *args,
                input=transaction(daily, scores))
    else:
        execute("db", "psql", *args, input=transaction(daily, scores))
    (OUT/"publication.json").write_text(json.dumps(dict(manifest=manifest, model_run=latest().name,
                                                       published=time.time(), rows=len(daily)), indent=2))


def dashboard():
    copy("superset", HERE/"dashboard.py", "/tmp/dashboard.py")
    result = execute("superset", "python", "/tmp/dashboard.py", stdout=subprocess.PIPE)
    print(result.stdout, flush=True)
    path = re.search(r"Dashboard path (/superset/dashboard/\d+/)", result.stdout)
    if not path:
        raise RuntimeError("Superset did not return the dashboard path")
    (OUT/"superset-path.txt").write_text(path[1], encoding="ascii")


def sample():
    state = read(OUT/"state.json") if (OUT/"state.json").exists() else {}
    stats = command("docker", "stats", "--no-stream", "--format", "{{json .}}", capture_output=True).stdout
    stream = None
    active = command("docker", "compose", "-f", "compose.phase2.yml", "--profile", "*", "ps", "-q", "continuous",
                     capture_output=True).stdout.strip()
    if active:
        progress = subprocess.run(["docker", "exec", active, "cat", "/tmp/progress.json"],
                                  text=True, capture_output=True)
        if not progress.returncode:
            stream = json.loads(progress.stdout)
    # Use the same clock as Prometheus even when the SSH VM differs from Windows.
    sampled = execute("exporter", "python", "-c", "import time;print(time.time())",
                      capture_output=True)
    if stream:
        started = subprocess.run(["docker", "inspect", "--format", "{{.State.StartedAt}}", active],
                                 text=True, capture_output=True)
        stream = fresh_progress(stream, started.stdout, float(sampled.stdout))
    text = render(read(Path("data/phase3/quality.json")), read(latest()/"manifest.json"), state,
                  [json.loads(line) for line in stats.splitlines()], stream, float(sampled.stdout))
    (OUT/"snapshot.txt").write_text(text, encoding="ascii", newline="\n")
    temp = "/metrics/"+uuid4().hex+".tmp"
    copy("exporter", OUT/"snapshot.txt", temp)
    execute("exporter", "mv", temp, "/metrics/snapshot.txt")


def watch():
    while True:
        try:
            sample()
        except (subprocess.CalledProcessError, json.JSONDecodeError) as exc:
            print(f"Collector retrying in 30s ({type(exc).__name__})", file=sys.stderr, flush=True)
        time.sleep(30)


def prometheus():
    provision(OUT)
    compose("up", "-d", "exporter")
    sample()
    compose("create", "prometheus")
    for name in ("rainpulse", "rules"):
        copy("prometheus", HERE/("prometheus.yml" if name == "rainpulse" else "rules.yml"),
             "/etc/prometheus/"+name+".yml")
    compose("start", "prometheus")


def monitoring():
    prometheus()
    grafana()


def grafana():
    provision(OUT)
    compose("create", "grafana")
    copy("grafana", OUT/"source.yml", "/etc/grafana/provisioning/datasources/rainpulse.yml")
    copy("grafana", OUT/"provider.yml", "/etc/grafana/provisioning/dashboards/rainpulse.yml")
    directory = OUT/"rainpulse"
    directory.mkdir(exist_ok=True)
    shutil.copyfile(OUT/"dashboard.json", directory/"dashboard.json")
    copy("grafana", directory, "/tmp/")
    compose("start", "grafana")


def orchestration():
    compose("up", "-d", "--wait", "--wait-timeout", "360", "airflow")
    execute("airflow", "mkdir", "-p", "/opt/airflow/dags")
    copy("airflow", HERE/"dag.py", "/opt/airflow/dags/rainpulse.py")
    for _ in range(20):
        result = execute("airflow", "airflow", "dags", "list", capture_output=True)
        if re.search(r"(?m)^rainpulse\s+\|", result.stdout):
            return
        time.sleep(3)
    raise RuntimeError("Airflow DAG not found")


def stage(name):
    if name == "availability":
        if not Path("configs/week.toml").is_file():
            raise FileNotFoundError("Missing week selection")
        if not Path("data/samples/926d925109f3").exists():
            command(".venv/Scripts/python.exe", "-m", "src.extraction", "discover", "--config", "configs/week.toml")
    elif name == "extract":
        folder = "data/samples/926d925109f3"
        if not Path(folder).exists():
            command(".venv/Scripts/python.exe", "-m", "src.extraction", "fetch", "--config", "configs/week.toml")
        command(".venv/Scripts/python.exe", "-m", "src.extraction.audit", folder, "--config", "configs/week.toml")
    elif name == "windows_publish":
        command(shutil.which("pwsh") or "powershell", "-NoProfile", "-File",
                "scripts/phase5-postgres.ps1", "publish")
        preview()
    elif name == "publish":
        compose("up", "-d", "--wait", "db")
        publish()
    elif name == "metadata":
        preview()
        report = read(OUT/"publication.json")
        report.update(quality=read(Path("data/phase3/quality.json")), evaluation=read(latest()/"metrics.json"))
        (OUT/"report.json").write_text(json.dumps(report, indent=2))
    else:
        script = {"bronze": "phase2", "quality_silver_gold_cube": "phase3",
                  "features_training_predictions": "phase4"}[name]
        command(shutil.which("pwsh") or "powershell", "-NoProfile", "-File", "scripts/"+script+".ps1")


def check_stream():
    if command("docker", "compose", "-f", "compose.phase2.yml", "--profile", "*", "ps", "-q", "continuous",
               capture_output=True).stdout.strip():
        raise RuntimeError("Stop continuous streaming before using the same checkpoint")


def execute_stage(name, folder, ticket, state):
    start = time.monotonic()
    print("Running", name, flush=True)
    with (folder/(ticket+".log")).open("w") as log:
        result = subprocess.run([sys.executable, __file__, "stage", name], stdout=log, stderr=subprocess.STDOUT)
    state["durations"][name] = round(time.monotonic()-start, 3)
    if name == "quality_silver_gold_cube":
        state["quality_failed"] = int(bool(result.returncode))
    if result.returncode or name in ("metadata", "windows_publish"):
        state["pipeline_failed"] = int(bool(result.returncode))
    (OUT/"state.json").write_text(json.dumps(state, indent=2))
    return result.returncode


def local():
    check_stream()
    folder = OUT/("local_"+uuid4().hex)
    folder.mkdir()
    state = {"durations": {}, "run": folder.name}
    for name in ("availability", "extract", "bronze", "quality_silver_gold_cube",
                 "features_training_predictions", "windows_publish"):
        if execute_stage(name, folder, name, state):
            raise RuntimeError(f"See {folder}/{name}.log")
    compose("up", "-d", "exporter")
    sample()
    print("Reports in", OUT, "and logs in", folder)


def run():
    check_stream()
    run_id = "pilot_"+uuid4().hex
    folder = OUT/run_id
    folder.mkdir()
    remote = "/tmp/"+run_id
    execute("airflow", "mkdir", remote)
    execute("airflow", "airflow", "dags", "trigger", "-r", run_id, "rainpulse")
    state = {"durations": {}, "run": run_id}
    handled = set()
    deadline = time.monotonic()+7200
    while time.monotonic() < deadline:
        tickets = execute("airflow", "ls", remote, capture_output=True).stdout.splitlines()
        for ticket in tickets:
            if ticket in handled or not re.fullmatch("[a-z_]+_[12]", ticket):
                continue
            handled.add(ticket)
            name = ticket.rsplit("_", 1)[0]
            failed = execute_stage(name, folder, ticket, state)
            execute("airflow", "touch", remote+"/"+ticket+(".error" if failed else ".ok"))
            if failed and ticket.endswith("_2"):
                raise RuntimeError(f"See {folder}/{ticket}.log")
            if name == "metadata" and not failed:
                for _ in range(12):
                    time.sleep(5)
                    response = execute("airflow", "airflow", "dags", "list-runs", "-d", "rainpulse",
                                       "-o", "json", capture_output=True)
                    # Airflow can emit progress lines before its JSON output.
                    lines = response.stdout.splitlines()
                    first = next(i for i, line in enumerate(lines) if line.strip() in ("[", "[]")
                                 or line.lstrip().startswith("[{"))
                    runs, _ = json.JSONDecoder().raw_decode("\n".join(lines[first:]).lstrip())
                    status = next((row["state"] for row in runs if row["run_id"] == run_id), None)
                    if status in ("failed", "success"):
                        state["airflow"] = status
                        state["pipeline_failed"] = int(status != "success")
                        (OUT/"state.json").write_text(json.dumps(state, indent=2))
                        if status != "success":
                            raise RuntimeError(f"Airflow marked {run_id} as failed")
                        print("Airflow verified", run_id)
                        return
                raise TimeoutError(f"Airflow has not confirmed {run_id}")
        time.sleep(5)
    raise TimeoutError(run_id)


if __name__ == "__main__":
    actions = dict(preview=preview, publish=publish, native=lambda: publish(True),
                   dashboard=dashboard, monitoring=monitoring, sample=sample, watch=watch,
                   orchestration=orchestration, run=run, stage=stage, local=local, prometheus=prometheus,
                   grafana=grafana)
    actions[sys.argv[1]](*sys.argv[2:])
