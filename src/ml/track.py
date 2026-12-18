"""Log a completed RainPulse experiment to a local MLflow store."""
import json
from pathlib import Path
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import mlflow


def track(root):
    runs = json.loads((root/"runs.json").read_text())
    manifest = json.loads((root/"manifest.json").read_text())
    report = json.loads((root/"metrics.json").read_text())
    mlflow.set_tracking_uri(Path("data/ml/mlruns").resolve().as_uri())
    mlflow.set_experiment("RainPulse Casablanca")
    for name, item in runs["models"].items():
        with mlflow.start_run(run_name=name) as run:
            mlflow.log_params(dict(model=name, dataset=manifest["sha256"], product=manifest["product"],
                                   **runs["periods"], **item["params"]))
            mlflow.set_tag("selected", name == report["selected"])
            mlflow.log_metric("fit_and_score_seconds", item["seconds"])
            mlflow.log_dict({"pipeline_inputs": runs["features"] if name in ("linear", "forest", "gbt")
                             else item["params"], "clip_min_mm": 0}, "configuration.json")
            for part, scores in report["metrics"][name].items():
                mlflow.log_metrics({part+"_"+k: v for k, v in scores.items() if v is not None})
            for file in ("manifest.json", "metrics.json"):
                mlflow.log_artifact(str(root/file))
            if name == "climatology":
                mlflow.log_artifact(str(root/"climatology.json"))
            elif name != "persistence":
                mlflow.log_artifacts(str(root/name), "pipeline")
            mlflow.log_dict({"rows": item["rows"]}, "predictions.json")
            fig, axes = plt.subplots(1, 2, figsize=(9, 4), layout="constrained")
            for ax, part in zip(axes, ["validation", "test"]):
                rows = [r for r in item["rows"] if r["split"] == part]
                limit = max(1, max(max(r["mm"], r["prediction"]) for r in rows))
                ax.plot([0, limit], [0, limit], "--", color="grey")
                ax.scatter([r["mm"] for r in rows], [r["prediction"] for r in rows], alpha=.5)
                ax.set(title=part.title(), xlabel="IMERG (mm)", ylabel="Predicted (mm)")
            fig.suptitle(name.title() + " | Casablanca daily rainfall")
            fig.savefig(root/(name+".png"))
            plt.close(fig)
            mlflow.log_artifact(str(root/(name+".png")))
            print(name, run.info.run_id)


if __name__ == "__main__":
    track(Path(sys.argv[1]))
