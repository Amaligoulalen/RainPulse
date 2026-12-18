import unittest
from datetime import date

from src.ml.daily import name, parse
from src.ml.evaluate import metrics, evaluate


class PilotTests(unittest.TestCase):
    def test_nasa_grid(self):
        day = date(2024, 1, 1)
        text = "\n".join(["Dataset: " + name(day), "precipitation.lat,33.45,33.55,33.65,33.75"] +
                         [f"precipitation.precipitation[precipitation.time=16066][precipitation.lon={lon}],0,1,2,3"
                          for lon in (-7.75, -7.65, -7.55, -7.45)])
        self.assertEqual(parse(day, text)[33.55, -7.75], 1)
        for bad in ("-9999", "NaN", "inf"):
            with self.assertRaises(ValueError):
                parse(day, text.replace(",0,", "," + bad + ","))
        with self.assertRaises(ValueError):
            parse(day, text.replace("16066", "16067"))

    def test_undefined_scores(self):
        m = metrics([dict(mm=0, prediction=1)])
        self.assertIsNone(m["r2"])
        self.assertIsNone(m["wet_mae"])
        self.assertEqual(m["bias"], 1)

    def test_selection_excludes_test(self):
        def model(val, test):
            return dict(rows=[dict(split="validation", mm=1, prediction=val),
                              dict(split="test", mm=20, prediction=test)])
        result = evaluate({"a": model(1, 0), "b": model(0, 20)})
        self.assertEqual(result["selected"], "a")
        self.assertEqual(result["metrics"]["a"]["test"]["heavy_mae"], 20)
        self.assertEqual(result["metrics"]["b"]["test"]["heavy_hits"], 1)
