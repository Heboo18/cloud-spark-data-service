"""Download the two suggested UCI datasets and register them in the service.

Run on the VM:  docker compose exec web python /scripts/fetch_datasets.py
  - Covertype (581,012 rows, 54 features, 7 forest cover classes): classification + K-Means
  - Online Retail II (~1,067,000 invoice lines, 2009-2011): FP-Growth + time aggregation
Also writes CSV copies to /data/tmp so you can download them and test the upload page.
"""
import gzip
import io
import os
import shutil
import sys
import urllib.request
import zipfile

sys.path.insert(0, "/app")
import pandas as pd  # noqa: E402

import uploads  # noqa: E402
from spark_jobs.common import path  # noqa: E402

COVTYPE_URL = "https://archive.ics.uci.edu/static/public/31/covertype.zip"
RETAIL_URL = "https://archive.ics.uci.edu/static/public/502/online+retail+ii.zip"

COV_COLS = (["Elevation", "Aspect", "Slope", "Horizontal_Distance_To_Hydrology",
             "Vertical_Distance_To_Hydrology", "Horizontal_Distance_To_Roadways", "Hillshade_9am",
             "Hillshade_Noon", "Hillshade_3pm", "Horizontal_Distance_To_Fire_Points"]
            + [f"Wilderness_Area{i}" for i in range(1, 5)] + [f"Soil_Type{i}" for i in range(1, 41)]
            + ["Cover_Type"])


def download(url):
    print("Downloading", url)
    with urllib.request.urlopen(url, timeout=600) as r:
        return r.read()


def covertype():
    z = zipfile.ZipFile(io.BytesIO(download(COVTYPE_URL)))
    name = next(n for n in z.namelist() if n.endswith(".gz") or n.endswith(".data"))
    raw = z.read(name)
    if name.endswith(".gz"):
        raw = gzip.decompress(raw)
    df = pd.read_csv(io.BytesIO(raw), header=None, names=COV_COLS)
    out = path("tmp", "covertype.csv")
    df.to_csv(out, index=False)
    return out


def retail():
    z = zipfile.ZipFile(io.BytesIO(download(RETAIL_URL)))
    name = next(n for n in z.namelist() if n.endswith(".xlsx"))
    print("Converting Excel to CSV (takes a few minutes)...")
    sheets = pd.read_excel(io.BytesIO(z.read(name)), sheet_name=None)
    df = pd.concat(sheets.values(), ignore_index=True)
    df.columns = [c.replace(" ", "_") for c in df.columns]
    out = path("tmp", "online_retail_ii.csv")
    df.to_csv(out, index=False)
    return out


if __name__ == "__main__":
    os.makedirs(path("tmp"), exist_ok=True)
    for fn, title in [(covertype, "Covertype (UCI)"), (retail, "Online Retail II (UCI)")]:
        csv = fn()
        copy = csv + ".copy.csv"
        shutil.copy(csv, copy)
        ds = uploads.register_file(copy, os.path.basename(csv), title, source="UCI repository")
        print(f"Registered {title}: {ds['id']} ({ds['size_bytes'] / 1e6:.1f} MB)")
    print("Done. CSV copies are in", path("tmp"))
