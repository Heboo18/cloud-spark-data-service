"""Upload handling: saves files, converts unsupported formats to CSV and reads the schema."""
import csv
import gzip
import os
import shutil
import zipfile

import pandas as pd

import store
from common import clean_names, path

SPARK_FORMATS = {"csv": "csv", "json": "json", "jsonl": "json", "parquet": "parquet"}
CONVERTIBLE = {"xlsx", "xls", "data", "txt", "pdf"}
ALLOWED = set(SPARK_FORMATS) | CONVERTIBLE | {"zip", "gz"}

# Column names of the UCI Covertype file (covtype.data has no header row)
COVTYPE_COLS = (["Elevation", "Aspect", "Slope", "Horizontal_Distance_To_Hydrology",
                 "Vertical_Distance_To_Hydrology", "Horizontal_Distance_To_Roadways", "Hillshade_9am",
                 "Hillshade_Noon", "Hillshade_3pm", "Horizontal_Distance_To_Fire_Points"]
                + [f"Wilderness_Area{i}" for i in range(1, 5)] + [f"Soil_Type{i}" for i in range(1, 41)]
                + ["Cover_Type"])


def detect_sep(file_path):
    with open(file_path, "r", encoding="utf-8", errors="replace") as f:
        sample = f.read(65536)
    try:
        return csv.Sniffer().sniff(sample, delimiters=",;\t|").delimiter
    except csv.Error:
        return ","


def ext_of(filename):
    return filename.rsplit(".", 1)[-1].lower() if "." in filename else ""


def _pandas_type(dtype):
    k = getattr(dtype, "kind", "O")
    return {"i": "int", "u": "int", "f": "double", "b": "boolean", "M": "timestamp"}.get(k, "string")


def sniff_columns(file_path, fmt):
    """Read a small sample to list columns and approximate types (shown in forms)."""
    if fmt == "csv":
        sample = pd.read_csv(file_path, nrows=1000, low_memory=False, sep=detect_sep(file_path))
    elif fmt == "json":
        try:
            sample = pd.read_json(file_path, lines=True, nrows=1000)
        except ValueError:
            sample = pd.read_json(file_path).head(1000)
    elif fmt == "parquet":
        import pyarrow.parquet as pq
        src = file_path
        if os.path.isdir(file_path):
            files = sorted(f for f in os.listdir(file_path) if f.endswith(".parquet"))
            src = os.path.join(file_path, files[0])
        sample = pq.read_table(src).slice(0, 1000).to_pandas()
    else:
        raise ValueError(fmt)
    names = clean_names(sample.columns)
    return [{"name": n, "type": _pandas_type(sample[c].dtype)} for n, c in zip(names, sample.columns)]


def _text_to_csv(src, dst):
    """Text file -> one row per non-empty line (columns: line_no, text)."""
    rows = []
    with open(src, "r", encoding="utf-8", errors="replace") as f:
        for i, line in enumerate(f, 1):
            if line.strip():
                rows.append({"line_no": i, "text": line.strip()})
    pd.DataFrame(rows, columns=["line_no", "text"]).to_csv(dst, index=False)


def _pdf_to_csv(src, dst):
    """PDF file -> one row per non-empty line of text (columns: page, line_no, text)."""
    from pypdf import PdfReader
    rows = []
    for p, page in enumerate(PdfReader(src).pages, 1):
        for i, line in enumerate((page.extract_text() or "").splitlines(), 1):
            if line.strip():
                rows.append({"page": p, "line_no": i, "text": line.strip()})
    pd.DataFrame(rows, columns=["page", "line_no", "text"]).to_csv(dst, index=False)


def _data_to_csv(src, dst, original_name=""):
    """Headerless comma-separated .data files (UCI style)."""
    df = pd.read_csv(src, header=None, low_memory=False)
    if "covtype" in original_name.lower() and df.shape[1] == len(COVTYPE_COLS):
        df.columns = COVTYPE_COLS
    else:
        df.columns = [f"c{i}" for i in range(df.shape[1])]
    df.to_csv(dst, index=False)


def _excel_to_csv(src, dst):
    sheets = pd.read_excel(src, sheet_name=None)
    df = pd.concat(sheets.values(), ignore_index=True)
    df.to_csv(dst, index=False)


def register_file(src_path, original_name, display_name=None, source="upload", move=True):
    """Store a local file as a new dataset (converting it if necessary)."""
    ext = ext_of(original_name)
    if ext not in ALLOWED:
        raise ValueError(f"Unsupported file type '.{ext}'. Use CSV, JSON, Parquet, TXT, PDF, ZIP or Excel.")
    ds_id = store.new_id("ds")
    folder = path("datasets", ds_id)
    os.makedirs(folder, exist_ok=True)
    converted_from = None
    try:
        if ext == "zip":
            with zipfile.ZipFile(src_path) as z:
                members = [m for m in z.namelist() if ext_of(m) in (set(SPARK_FORMATS) | CONVERTIBLE | {"gz"})
                           and not m.startswith("__MACOSX")]
                if not members:
                    raise ValueError("The ZIP file does not contain a supported data file.")
                inner = max(members, key=lambda m: z.getinfo(m).file_size)
                tmp = os.path.join(folder, "unzipped." + ext_of(inner))
                with z.open(inner) as fi, open(tmp, "wb") as fo:
                    shutil.copyfileobj(fi, fo)
            if move:
                os.remove(src_path)
            src_path, original_name = tmp, os.path.basename(inner)
            ext = ext_of(original_name)
        if ext == "gz":
            inner_name = original_name[:-3]
            tmp = os.path.join(folder, "gunzipped." + ext_of(inner_name))
            with gzip.open(src_path, "rb") as fi, open(tmp, "wb") as fo:
                shutil.copyfileobj(fi, fo)
            if move or src_path.startswith(folder):
                os.remove(src_path)
            src_path, original_name = tmp, inner_name
        return _finish(ds_id, folder, src_path, original_name, display_name, source, move=move,
                       converted_from=converted_from)
    except Exception:
        shutil.rmtree(folder, ignore_errors=True)
        raise


def _finish(ds_id, folder, src_path, original_name, display_name, source, move=True, converted_from=None):
    ext = ext_of(original_name)
    if ext in CONVERTIBLE:
        dst = os.path.join(folder, "data.csv")
        if ext == "data":
            _data_to_csv(src_path, dst, original_name)
        elif ext == "txt":
            _text_to_csv(src_path, dst)
        elif ext == "pdf":
            _pdf_to_csv(src_path, dst)
        else:
            _excel_to_csv(src_path, dst)
        if move or src_path.startswith(folder):
            os.remove(src_path)
        fmt, rel, converted_from = "csv", os.path.join("datasets", ds_id, "data.csv"), ext
    else:
        fmt = SPARK_FORMATS[ext]
        fname = "data." + ("json" if fmt == "json" else ext)
        dst = os.path.join(folder, fname)
        (shutil.move if move or src_path.startswith(folder) else shutil.copy)(src_path, dst)
        rel = os.path.join("datasets", ds_id, fname)
    meta = {
        "id": ds_id,
        "name": display_name or os.path.splitext(os.path.basename(original_name))[0],
        "original_file": os.path.basename(original_name),
        "format": fmt, "path": rel, "columns": sniff_columns(path(rel), fmt),
        "size_bytes": store.dir_size(path(rel)), "created": store.now_iso(),
        "source": source, "converted_from": converted_from,
    }
    if fmt == "csv":
        meta["sep"] = detect_sep(path(rel))
    return store.save_dataset(meta, upload_data=True)
