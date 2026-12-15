"""
validate_media.py  --  Bronze -> Silver step for E-MM1 media (images and point clouds)

What it does
------------
1. Reads an E-MM1 "infos" CSV (e.g. infos/image.csv or infos/points.csv).
2. For every row, finds the raw file in the Bronze media folder and checks it:
     images:       exists? opens? decodes? size and color mode? near-duplicate (perceptual hash)?
     point clouds: exists? loads? shape (N, >=3)? any NaN/Inf? empty or flat (degenerate)?
3. Writes a standardized copy of every VALID file to the Silver media folder:
     images       -> silver/media/image/<id>.jpg   (RGB JPEG, longest side <= 512 px)
     point clouds -> silver/media/points/<id>.npz  (float32, centered, unit sphere, exactly 2048 points)
4. Writes ONE row per input row (valid or not) to a Parquet "manifest":
     silver/manifests/<modality>_manifest.parquet
   The manifest is the veracity record: status, error, measurements, checksum, Silver path.

CSV in, Parquet out
-------------------
The E-MM1 files on GitHub are CSV, and Bronze keeps them unchanged. Everything this
pipeline WRITES (Silver and Gold) is Parquet: typed columns, compressed, and DuckDB
reads it far faster than CSV.

Usage
-----
    python validate_media.py --modality image  --infos infos/image.csv  \
        --bronze ./lake/bronze/media --silver ./lake/silver --limit 5000
    python validate_media.py --modality points --infos infos/points.csv \
        --bronze ./lake/bronze/media --silver ./lake/silver --limit 5000

Then copy the result to MinIO, e.g.:  mc mirror ./lake/silver minio/lake/silver

Requirements:  pip install pillow numpy pandas pyarrow
"""

import argparse
import hashlib
import time
from pathlib import Path

import numpy as np
import pandas as pd
from PIL import Image, UnidentifiedImageError

# ---------------------------------------------------------------------------
# Adjust these after looking at the real infos CSV headers (run: head -3 infos/image.csv)
# ---------------------------------------------------------------------------
ID_COLUMN = {"image": "encord_image_id", "points": "encord_points_id"}
FOLDER_COLUMN = "save_folder"
FILE_COLUMN = "file_name"
LICENSE_COLUMN = "dataset_license"   # may be absent; handled below

MAX_IMAGE_SIDE = 512     # Silver thumbnails: longest side in pixels
MIN_IMAGE_SIDE = 32      # anything smaller is flagged as too small
N_POINTS = 2048          # every Silver point cloud gets exactly this many points
RNG = np.random.default_rng(42)   # fixed seed, so reruns give the same Silver files


def bronze_path(bronze_root: Path, modality: str, row) -> Path:
    """Where the downloaded raw file lives.

    DOWNLOAD.md puts files in <save_folder>/<modality>/<file_name>,
    where save_folder is e-mm1_100m_only, e-mm1_1m_only or shared.
    Check this against your own download and change it if needed.
    """
    return bronze_root / str(row[FOLDER_COLUMN]) / modality / str(row[FILE_COLUMN])


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


# ---------------------------------------------------------------------------
# Images
# ---------------------------------------------------------------------------
def average_hash(img: Image.Image) -> str:
    """64-bit perceptual hash: shrink to 8x8 grayscale, 1 bit per pixel above the mean.
    Near-identical images get the same (or a very close) hash."""
    small = np.asarray(img.convert("L").resize((8, 8), Image.Resampling.LANCZOS), dtype=np.float32)
    bits = (small > small.mean()).flatten()
    return f"{int(''.join('1' if b else '0' for b in bits), 2):016x}"


def process_image(src: Path, dst: Path) -> dict:
    rec = {}
    # 1) verify() catches truncated or corrupt files without fully decoding them
    with Image.open(src) as img:
        img.verify()
    # 2) verify() leaves the file unusable, so open it again for real work
    with Image.open(src) as img:
        img.load()
        rec.update(width=img.width, height=img.height, mode=img.mode, format=img.format)
        if min(img.width, img.height) < MIN_IMAGE_SIDE:
            rec.update(status="too_small", error=f"{img.width}x{img.height}")
            return rec
        rgb = img.convert("RGB")                 # CMYK, palette, grayscale, RGBA -> RGB
        rgb.thumbnail((MAX_IMAGE_SIDE, MAX_IMAGE_SIDE))   # keeps aspect ratio
        rec["phash"] = average_hash(rgb)
        dst.parent.mkdir(parents=True, exist_ok=True)
        rgb.save(dst, "JPEG", quality=90)
        rec.update(silver_width=rgb.width, silver_height=rgb.height, status="ok")
    return rec


# ---------------------------------------------------------------------------
# Point clouds
# ---------------------------------------------------------------------------
def load_points(src: Path) -> np.ndarray:
    """Return an (N, C) array, C >= 3 (x, y, z, optionally r, g, b).
    Handles a plain .npy array, a .npy holding a dict (OpenShape style, key 'xyz'),
    and .npz archives."""
    if src.suffix == ".npz":
        with np.load(src) as z:
            key = "xyz" if "xyz" in z.files else z.files[0]
            xyz = z[key]
            rgb = z["rgb"] if "rgb" in z.files else None
    else:
        obj = np.load(src, allow_pickle=True)   # only for files you downloaded yourself
        if obj.dtype == object:                 # a pickled dict
            d = obj.item()
            xyz, rgb = np.asarray(d["xyz"]), d.get("rgb")
        else:
            xyz, rgb = obj, None
    xyz = np.asarray(xyz, dtype=np.float64)
    if rgb is not None and len(rgb) == len(xyz):
        xyz = np.hstack([xyz, np.asarray(rgb, dtype=np.float64)])
    return xyz


def process_points(src: Path, dst: Path) -> dict:
    pts = load_points(src)
    rec = {"n_points_raw": int(pts.shape[0]) if pts.ndim == 2 else None,
           "n_channels": int(pts.shape[1]) if pts.ndim == 2 else None}

    if pts.ndim != 2 or pts.shape[1] < 3:
        return {**rec, "status": "bad_shape", "error": f"shape {pts.shape}"}
    if pts.shape[0] == 0:
        return {**rec, "status": "empty", "error": "0 points"}
    if not np.isfinite(pts).all():
        return {**rec, "status": "nan_values",
                "error": f"{int((~np.isfinite(pts)).sum())} non-finite values"}

    xyz = pts[:, :3]
    extent = xyz.max(axis=0) - xyz.min(axis=0)
    rec.update(extent_x=float(extent[0]), extent_y=float(extent[1]), extent_z=float(extent[2]))
    if (extent < 1e-6).sum() >= 2:   # collapsed to a line or a point
        return {**rec, "status": "degenerate", "error": f"extent {extent.round(6).tolist()}"}

    # Normalize: center at the centroid, scale so the farthest point is at distance 1
    xyz = xyz - xyz.mean(axis=0)
    xyz = xyz / np.linalg.norm(xyz, axis=1).max()

    # Resample to exactly N_POINTS (with replacement only if the cloud is smaller)
    idx = RNG.choice(len(xyz), N_POINTS, replace=len(xyz) < N_POINTS)
    out = {"xyz": xyz[idx].astype(np.float32)}
    if pts.shape[1] >= 6:
        out["rgb"] = pts[idx, 3:6].astype(np.float32)

    dst.parent.mkdir(parents=True, exist_ok=True)
    np.savez_compressed(dst, **out)
    rec.update(has_color=pts.shape[1] >= 6, n_points_silver=N_POINTS, status="ok")
    return rec


# ---------------------------------------------------------------------------
# Main loop: every infos row becomes exactly one manifest row
# ---------------------------------------------------------------------------
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--modality", choices=["image", "points"], required=True)
    ap.add_argument("--infos", type=Path, required=True)
    ap.add_argument("--bronze", type=Path, required=True)
    ap.add_argument("--silver", type=Path, required=True)
    ap.add_argument("--limit", type=int, default=None, help="process only the first N rows")
    args = ap.parse_args()

    id_col = ID_COLUMN[args.modality]
    infos = pd.read_csv(args.infos, nrows=args.limit, dtype=str)
    ext = ".jpg" if args.modality == "image" else ".npz"
    worker = process_image if args.modality == "image" else process_points

    records, t0 = [], time.time()
    for i, row in enumerate(infos.itertuples(index=False), 1):
        row = row._asdict()
        item_id = row[id_col]
        src = bronze_path(args.bronze, args.modality, row)
        dst = args.silver / "media" / args.modality / f"{item_id}{ext}"

        rec = {"item_id": item_id, "modality": args.modality,
               "bronze_path": str(src),
               "dataset_license": row.get(LICENSE_COLUMN),
               "status": None, "error": None}

        if not src.exists():
            rec.update(status="missing", error="file not found in Bronze")
        else:
            rec.update(bytes=src.stat().st_size, sha256=sha256(src))
            try:
                rec.update(worker(src, dst))
            except (UnidentifiedImageError, OSError, ValueError, KeyError, EOFError) as e:
                rec.update(status="corrupt", error=f"{type(e).__name__}: {e}"[:300])

        rec["silver_path"] = str(dst) if rec["status"] == "ok" else None
        records.append(rec)
        if i % 1000 == 0:
            print(f"  {i:,} rows  ({time.time() - t0:.0f}s)")

    manifest = pd.DataFrame(records)
    manifest["validated_at"] = pd.Timestamp.now(tz="UTC")

    # Images only: mark exact-content and near duplicates (same perceptual hash)
    if args.modality == "image" and "phash" in manifest:
        manifest["is_dup_exact"] = manifest.duplicated("sha256", keep="first") & manifest["sha256"].notna()
        manifest["is_dup_near"] = manifest.duplicated("phash", keep="first") & manifest["phash"].notna()

    out = args.silver / "manifests" / f"{args.modality}_manifest.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    manifest.to_parquet(out, index=False)

    print(f"\nWrote {len(manifest):,} rows -> {out}")
    print(manifest["status"].value_counts().to_string())


if __name__ == "__main__":
    main()
