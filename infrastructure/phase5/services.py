"""Smoke tests on the Compose network, including optional staged startup."""
import json
import subprocess
import sys
import time
from pilot import OUT, compose, execute, grafana, orchestration, dashboard

IMAGES = {"grafana": "grafana/grafana:11.6.5", "superset": "apache/superset:4.1.2",
          "airflow": "apache/airflow:2.10.5"}

PROBE = """
import base64, json, math, sys, urllib.parse, urllib.request
base = sys.argv[1]
headers = {}
if base.startswith("http://grafana:"):
    credentials = base64.b64encode(("admin:"+sys.stdin.read().strip()).encode()).decode()
    headers["Authorization"] = "Basic "+credentials
def get(path):
    req = urllib.request.Request(base+path, headers=headers)
    with urllib.request.urlopen(req, timeout=15) as r:
        return json.load(r)
if headers:
    assert get("/api/health")["database"] == "ok"
    panels = get("/api/dashboards/uid/rainpulse")["dashboard"]["panels"]
    assert len(panels) == 13
    assert get("/api/datasources/uid/rainpulse/health")["status"].lower() == "ok"
    print("Verified 13 Grafana panels and the Prometheus data source")
    if sys.argv[2] == "live":
        def query(expr):
            path = "/api/datasources/proxy/uid/rainpulse/api/v1/query?"
            data = get(path + urllib.parse.urlencode({"query": expr}))["data"]["result"]
            values = [float(row["value"][1]) for row in data]
            if not values or not all(map(math.isfinite, values)):
                raise ValueError("Missing current reading for " + expr)
            return values
        assert query('up{job="rainpulse"}') == [1]
        for panel in panels:
            values = query(panel["targets"][0]["expr"])
            print(panel["title"], "=", values[0] if len(values)==1 else str(len(values))+" series")
        assert 0 <= query("time()-rainpulse_sample_timestamp_seconds")[0] < 180
else:
    def metric(q):
        values = get("/api/v1/query?query="+q)["data"]["result"]
        assert len(values)==1, q
        return float(values[0]["value"][1])
    assert metric('up%7Bjob%3D%22rainpulse%22%7D') == 1
    assert 0 <= metric("time()-rainpulse_sample_timestamp_seconds") < 180
    for name, n in (("bronze",10752),("silver",6048),("quarantine",4704),("pipeline_failed",0)):
        assert metric("rainpulse_"+name) == n, name
    rules = get("/api/v1/rules")["data"]["groups"]
    assert sum(len(g["rules"]) for g in rules)==3
    print("Verified Prometheus target, freshness, counts and three rules")
"""


def probe(service, live=False):
    password = ""
    if service == "grafana":
        password = dict(line.split("=", 1) for line in (OUT/".env").read_text().splitlines() if "=" in line)["RP_ADMIN"]
    address = {"grafana": "http://grafana:3000", "prometheus": "http://prometheus:9090"}[service]
    for i in range(15):
        try:
            result = execute("exporter", "python", "-c", PROBE, address, "live" if live else "basic",
                             input=password, capture_output=True)
            print(result.stdout.strip(), flush=True)
            return
        except subprocess.CalledProcessError as exc:
            if i == 14:
                detail = exc.stderr.strip().splitlines()[-1:] or ["no response"]
                raise RuntimeError(f"{service} failed its network check: {detail[0]}") from None
            time.sleep(5)


def check_db():
    result = execute("db", "psql", "-X", "-At", "-U", "postgres", "-d", "rainpulse", "-c",
                     """SET ROLE pulse_reader;
                     SELECT count(*),count(predicted_mm),count(*) FILTER (WHERE severity='heavy'),
                     (SELECT count(*) FROM pulse.scores),has_table_privilege(current_user,'pulse.daily','UPDATE')
                     FROM pulse.daily""", capture_output=True)
    if result.stdout.strip().splitlines()[-1] != "900|252|18|10|f":
        raise RuntimeError("Docker SQL verification failed")
    print("Verified PostgreSQL rows and reader privileges", flush=True)


def loaded(tag):
    return not subprocess.run(["docker", "image", "inspect", tag],
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode


def check_pending():
    status = {}
    target = OUT/"service-checks.json"

    def record(service, message):
        status[service] = {"result": message, "checked_at": time.time()}
        target.write_text(json.dumps(status, indent=2))
        print(service, message, flush=True)

    check_db()
    record("db", "verified")
    probe("prometheus")
    record("prometheus", "verified")
    pending = set(IMAGES)
    for service in sorted(pending):
        record(service, "waiting for local image")
    deadline = time.monotonic()+8*3600
    while pending and time.monotonic() < deadline:
        for name in sorted(pending):
            if not loaded(IMAGES[name]):
                continue
            pending.remove(name)
            record(name, "checking")
            try:
                if name == "grafana":
                    grafana()
                    probe("grafana")
                    record(name, "verified")
                elif name == "superset":
                    compose("up", "-d", "--wait", "--wait-timeout", "420", "superset")
                    dashboard()
                    record(name, "dashboard setup completed")
                else:
                    orchestration()
                    record(name, "scheduler and DAG discovery verified")
            except Exception as exc:
                record(name, "check failed: "+type(exc).__name__)
            finally:
                if name in ("superset", "airflow"):
                    compose("stop", name)
        if pending:
            time.sleep(60)
    if pending or any("failed" in s["result"] for s in status.values()):
        raise SystemExit("See data/phase5/service-checks.json")


def verify_stack():
    """Refresh the report after a scheduler run with the dashboards restored."""
    state = json.loads((OUT/"state.json").read_text())
    checks = {}
    def record(name, message):
        checks[name] = dict(result=message, checked_at=time.time())
        (OUT/"service-checks.json").write_text(json.dumps(checks, indent=2))
    check_db()
    record("db", "900 observations, 252 predictions and read-only access verified")
    probe("prometheus")
    record("prometheus", "fresh counts and three rules verified")
    probe("grafana")
    record("grafana", "13 panels and Prometheus connection verified")
    dashboard()
    record("superset", "nine chart queries and three saved filters verified")
    if state.get("airflow") != "success" or state.get("pipeline_failed") != 0 or len(state["durations"]) != 7:
        raise RuntimeError("No successful seven-stage scheduler run in state.json")
    record("airflow", "seven tasks completed in "+state["run"])


if __name__ == "__main__":
    if sys.argv[1:] == ["live"]:
        check_db()
        probe("prometheus")
        probe("grafana", live=True)
    elif sys.argv[1:] == ["wait"]:
        check_pending()
    elif sys.argv[1:] == ["full"]:
        verify_stack()
    else:
        check_db()
        probe("prometheus")
        if loaded(IMAGES["grafana"]):
            probe("grafana")
