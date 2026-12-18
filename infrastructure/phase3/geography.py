import hashlib
import json
from pathlib import Path
import shapely
from shapely.geometry import shape

BOUNDARY_HASH = "c65df4d31f6b204691a9cff88682c339d56ddec9ba7c5ba38ede3d841c89e424"

def boundaries():
    raw = Path("regions.geojson").read_bytes()
    if hashlib.sha256(raw).hexdigest() != BOUNDARY_HASH:
        raise ValueError("Unexpected boundary version")
    regions = {}
    for feature in json.loads(raw)["features"]:
        polygon = shape(feature["geometry"])
        if not polygon.is_valid:
            polygon = shapely.make_valid(polygon)
        shapely.prepare(polygon)
        regions[feature["properties"]["shapeName"]] = polygon
    return regions
