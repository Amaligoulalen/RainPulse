"""Bootstrap the local Superset dashboard through its authenticated REST API."""
import json
import os
import requests

session = requests.Session()
url = "http://127.0.0.1:8088/api/v1/"
session.headers.update({"Referer": url})


def api(method, path, body=None):
    response = session.request(method, url+path, json=body, timeout=60)
    response.raise_for_status()
    return response.json()


def ensure(kind, key, name, payload):
    query = {"filters": [{"col": key, "opr": "eq", "value": name}]}
    items = api("GET", kind+"/?q="+json.dumps(query))["result"]
    if items:
        return items[0]["id"]
    return api("POST", kind+"/", {key: name, **payload})["id"]


def setup(verify=False):
    auth = api("POST", "security/login", {"username": "admin", "password": os.environ["RP_ADMIN"],
                                          "provider": "db", "refresh": True})
    session.headers["Authorization"] = "Bearer "+auth["access_token"]
    session.headers["X-CSRFToken"] = api("GET", "security/csrf_token/")["result"]
    db = ensure("database", "database_name", "RainPulse", {
        "sqlalchemy_uri": "postgresql+psycopg2://pulse_reader:"+os.environ["RP_READER"]+"@db/rainpulse"})
    sets = {name: ensure("dataset", "table_name", name, {"database": db, "schema": "pulse"})
            for name in ("daily", "periods", "scores")}
    dash = ensure("dashboard", "dashboard_title", "RainPulse | Casablanca", {"published": True})
    position = {"DASHBOARD_VERSION_KEY": "v2",
                "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
                "GRID_ID": {"type": "GRID", "id": "GRID_ID", "parents": ["ROOT_ID"], "children": []}}
    chart_ids = []
    checks = []

    def metric(column, op="AVG"):
        return {"expressionType": "SIMPLE", "column": {"column_name": column},
                "aggregate": op, "label": op+"("+column+")", "hasCustomLabel": True}

    def chart(title, table, viz="table", **opts):
        ds = sets[table]
        params = dict(datasource=f"{ds}__table", viz_type=viz, row_limit=1000,
                      time_range="No filter", **opts)
        cid = ensure("chart", "slice_name", "RainPulse · "+title,
                     dict(datasource_id=ds, datasource_type="table", viz_type=viz,
                          params=json.dumps(params), dashboards=[dash]))
        if table == "daily":
            chart_ids.append(cid)
        checks.append((cid, ds, table, params))
        i = len(position["GRID_ID"]["children"])
        if i == 0 or len(position[f"ROW-{i}"]["children"]) == 2:
            i += 1
            rid = f"ROW-{i}"
            position["GRID_ID"]["children"].append(rid)
            position[rid] = dict(type="ROW", id=rid, children=[], parents=["ROOT_ID", "GRID_ID"],
                                 meta={"background": "BACKGROUND_TRANSPARENT"})
        rid, node = f"ROW-{i}", f"CHART-{cid}"
        position[rid]["children"].append(node)
        position[node] = dict(type="CHART", id=node, parents=["ROOT_ID", "GRID_ID", rid], children=[],
                              meta=dict(chartId=cid, width=6, height=48, sliceName=title))

    chart("Daily mean rainfall (mm)", "daily", "echarts_timeseries_line", x_axis="day",
          time_grain_sqla="P1D", metrics=[metric("actual_mm")], groupby=["region"])
    chart("Grid centres · mean rainfall (mm)", "daily", groupby=["latitude", "longitude"],
          metrics=[metric("actual_mm")], query_mode="aggregate")
    chart("Monthly and annual totals · null if incomplete", "periods", query_mode="aggregate",
          groupby=["period", "period_start", "region"], metrics=[metric("complete_mm"), metric("observed_days")])
    chart("Region comparison (mm)", "daily", "echarts_timeseries_bar", x_axis="region",
          metrics=[metric("actual_mm")])
    chart("Departure from earlier seasonal mean (mm)", "daily", "echarts_timeseries_bar",
          x_axis="day", time_grain_sqla="P1D", metrics=[metric("anomaly_mm")])
    chart("Longest dry spell to date (days)", "daily", "echarts_timeseries_line",
          x_axis="day", time_grain_sqla="P1D", metrics=[metric("dry_days", "MAX")])
    chart("Heavy cell-days ≥20 mm", "daily", query_mode="raw",
          all_columns=["day", "latitude", "longitude", "actual_mm"],
          adhoc_filters=[dict(expressionType="SIMPLE", subject="severity", operator="==",
                              comparator="heavy", clause="WHERE")])
    chart("Observed and selected model (mm)", "daily", "echarts_timeseries_line",
          x_axis="day", time_grain_sqla="P1D", metrics=[metric("actual_mm"), metric("predicted_mm")])
    chart("Validation and test errors (mm)", "scores", query_mode="raw",
          all_columns=["model", "split", "rmse", "mae", "bias", "r2", "wet_mae", "heavy_mae"])
    filters = []
    for col in ("day", "region", "severity"):
        filters.append(dict(id="NATIVE_FILTER-"+col, name=col.title(), filterType="filter_select",
                            type="NATIVE_FILTER", controlValues={"multiSelect": True},
                            targets=[{"datasetId": sets["daily"], "column": {"name": col}}],
                            defaultDataMask={}, cascadeParentIds=[], chartsInScope=chart_ids,
                            scope={"rootPath": ["ROOT_ID"], "excluded": [
                                item["meta"]["chartId"] for item in position.values()
                                if isinstance(item, dict) and item["type"] == "CHART"
                                and item["meta"]["chartId"] not in chart_ids]}))
    api("PUT", f"dashboard/{dash}", dict(position_json=json.dumps(position),
                                        json_metadata=json.dumps({"native_filter_configuration": filters})))
    if verify:
        saved = api("GET", f"dashboard/{dash}")["result"]
        if len(json.loads(saved["json_metadata"])["native_filter_configuration"]) != 3:
            raise RuntimeError("Superset filters were not saved")
        for cid, ds, table, params in checks:
            chart_info = api("GET", f"chart/{cid}")["result"]
            params = json.loads(chart_info["params"])
            if params["datasource"] != f"{ds}__table":
                raise RuntimeError(f"Chart {cid} is attached to another dataset")
            columns = params.get("all_columns", params.get("groupby", [])).copy()
            if "x_axis" in params:
                columns.insert(0, params["x_axis"])
            query = {"columns": columns, "metrics": params.get("metrics", []), "row_limit": 1000}
            if params.get("adhoc_filters"):
                query["filters"] = [{"col": "severity", "op": "==", "val": "heavy"}]
            response = api("POST", "chart/data", dict(datasource={"id": ds, "type": "table"},
                           queries=[query], result_format="json", result_type="full"))
            rows = response["result"][0]["data"]
            if not rows or (table == "scores" and len(rows) != 10) or (
                    params.get("adhoc_filters") and len(rows) != 18):
                raise RuntimeError(f"Unexpected row count for chart {cid}")
            print("Verified query", cid, len(rows), flush=True)
    print("Dashboard path", f"/superset/dashboard/{dash}/")


if __name__ == "__main__":
    setup(verify=True)
