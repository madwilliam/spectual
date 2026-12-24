#!/usr/bin/env python3
"""Inventory worldwide EMIT L2A data from an EC2 instance in us-west-2.

No raster data is downloaded. S3 ListObjectsV2 supplies exact object
sizes. Optional CMR harvesting supplies full granule metadata.
"""
import argparse
import csv
import gzip
import json
import re
import time
from collections import defaultdict
from pathlib import Path

import boto3
import earthaccess
import requests
from botocore.config import Config
from botocore.exceptions import ClientError
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from tqdm import tqdm

REGION = "us-west-2"
BUCKET = "lp-prod-protected"
CMR_URL = "https://cmr.earthdata.nasa.gov/search/granules.umm_json"
COLLECTIONS = {
    "EMITL2ARFL.001": "C2408750690-LPCLOUD",
    "EMITL2ARFL.002": "C4079844428-LPCLOUD",
    "EMITL2AMASK.002": "C3882545269-LPCLOUD",
    "EMITL2AMASK.003": "C4279547358-LPCLOUD",
}
PATTERN = re.compile(
    r"^EMIT_L2A_(RFLUNCERT|RFL|MASK)_(\d{3})_(\d{8}T\d{6})(?:_|\.|$)",
    re.I,
)


def human_size(n):
    size = float(n)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB", "PiB"):
        if size < 1024 or unit == "PiB":
            return f"{size:,.2f} {unit}"
        size /= 1024


def parse_key(key):
    """Support both old orbit/scene filenames and newer timestamp names."""
    name = key.rsplit("/", 1)[-1]
    m = PATTERN.match(name)
    if not m:
        return "", "other"
    kind, _, acquisition = m.groups()
    kind = kind.upper()
    if not name.lower().endswith(".nc"):
        kind = "other"
    return acquisition, kind


class S3Access:
    def __init__(self, auth):
        self.auth = auth
        self.client = None
        self.issued = 0

    def get_client(self, force=False):
        if force or self.client is None or time.monotonic() - self.issued > 45 * 60:
            creds = self.auth.get_s3_credentials(daac="LPDAAC")
            self.client = boto3.client(
                "s3", region_name=REGION,
                aws_access_key_id=creds["accessKeyId"],
                aws_secret_access_key=creds["secretAccessKey"],
                aws_session_token=creds["sessionToken"],
                config=Config(retries={"mode": "standard", "max_attempts": 8}),
            )
            self.issued = time.monotonic()
        return self.client

    def objects(self, prefix):
        token = None
        while True:
            options = {"Bucket": BUCKET, "Prefix": prefix, "MaxKeys": 1000}
            if token:
                options["ContinuationToken"] = token
            try:
                page = self.get_client().list_objects_v2(**options)
            except ClientError as exc:
                code = exc.response["Error"]["Code"]
                if code in {"ExpiredToken", "InvalidToken", "TokenRefreshRequired"}:
                    page = self.get_client(force=True).list_objects_v2(**options)
                else:
                    raise RuntimeError(
                        f"S3 listing failed for {prefix}: {code}. "
                        "Check EC2 region (us-west-2), Earthdata authorization, "
                        "and collection prefix. No complete total can be reported."
                    ) from exc
            yield from page.get("Contents", [])
            if not page.get("IsTruncated"):
                break
            next_token = page.get("NextContinuationToken")
            if not next_token or next_token == token:
                raise RuntimeError(f"Invalid S3 continuation token: {prefix}")
            token = next_token


def new_stats():
    return {"objects": 0, "bytes": 0, "netcdf_bytes": 0,
            "reflectance_scans": set(), "mask_scans": set()}


def update_stats(stats, size, acquisition, kind, is_nc):
    stats["objects"] += 1
    stats["bytes"] += size
    if is_nc:
        stats["netcdf_bytes"] += size
    if acquisition and kind == "RFL":
        stats["reflectance_scans"].add(acquisition)
    elif acquisition and kind == "MASK":
        stats["mask_scans"].add(acquisition)


def inventory(access, collections, out):
    by_collection = defaultdict(new_stats)
    by_year = defaultdict(new_stats)
    overall = new_stats()
    categories = defaultdict(int)
    unmatched_nc = 0
    path = out / "emit_s3_objects.csv"
    partial = path.with_suffix(".csv.part")
    with partial.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=[
            "collection", "acquisition_utc", "category", "size_bytes",
            "last_modified", "etag", "storage_class", "s3_url",
        ])
        writer.writeheader()
        for collection in collections:
            stats = by_collection[collection]
            with tqdm(desc=collection, unit="object", dynamic_ncols=True) as bar:
                for obj in access.objects(collection + "/"):
                    key = obj["Key"]
                    if key.endswith("/"):  # skip directory marker objects
                        continue
                    size = int(obj["Size"])
                    acquisition, kind = parse_key(key)
                    is_nc = key.lower().endswith(".nc")
                    if is_nc and kind == "other":
                        unmatched_nc += 1
                    year = acquisition[:4] if acquisition else "unknown"
                    for target in (overall, stats, by_year[year]):
                        update_stats(target, size, acquisition, kind, is_nc)
                    categories[kind] += size
                    writer.writerow({
                        "collection": collection,
                        "acquisition_utc": acquisition,
                        "category": kind,
                        "size_bytes": size,
                        "last_modified": obj["LastModified"].isoformat(),
                        "etag": obj.get("ETag", "").strip('"'),
                        "storage_class": obj.get("StorageClass", ""),
                        "s3_url": f"s3://{BUCKET}/{key}",
                    })
                    bar.update(1)
            print(f"{collection}: {stats['objects']:,} objects | "
                  f"{human_size(stats['bytes'])}")
            if not stats["objects"]:
                print("  WARNING: no objects returned for this prefix.")

    partial.replace(path)
    return by_collection, by_year, overall, categories, unmatched_nc


def harvest_cmr(collections, out):
    """Save complete CMR UMM-G records (footprints, times, links, etc.)."""
    session = requests.Session()
    session.headers["Client-Id"] = "emit-l2a-archive-inventory"
    session.mount("https://", HTTPAdapter(max_retries=Retry(
        total=6, backoff_factor=1, status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",),
    )))
    try:
        for collection in collections:
            path = out / f"{collection}_cmr.jsonl.gz"
            partial = path.with_suffix(".gz.part")
            params = {"collection_concept_id": COLLECTIONS[collection],
                      "page_size": 1000}
            token = None
            count = 0
            with gzip.open(partial, "wt", encoding="utf-8") as f, tqdm(
                desc=f"CMR {collection}", unit="granule", dynamic_ncols=True
            ) as bar:
                while True:
                    headers = {"CMR-Search-After": token} if token else {}
                    response = session.get(CMR_URL, params=params,
                                           headers=headers, timeout=(30, 180))
                    response.raise_for_status()
                    items = response.json()["items"]
                    if bar.total is None:
                        hits = response.headers.get("CMR-Hits")
                        if hits and hits.isdigit():
                            bar.total = int(hits)
                            bar.refresh()
                    if not items:
                        break
                    for item in items:
                        f.write(json.dumps(item, ensure_ascii=False) + "\n")
                    count += len(items)
                    bar.update(len(items))
                    next_token = response.headers.get("CMR-Search-After")
                    if not next_token:
                        if bar.total is not None and count < bar.total:
                            raise RuntimeError("CMR pagination stopped before all hits.")
                        if len(items) == params["page_size"] and bar.total is None:
                            raise RuntimeError("CMR pagination token missing.")
                        break
                    if next_token == token:
                        raise RuntimeError("Repeated CMR pagination token.")
                    token = next_token
            partial.replace(path)
            print(f"Saved {count:,} CMR records: {path}")
    finally:
        session.close()


def report(by_collection, by_year, overall, categories, unmatched_nc, out):
    lines = []
    def log(message=""):
        print(message)
        lines.append(message)
    log("\nEMIT L2A WORLDWIDE ARCHIVE")
    log(f"{'Collection/year':<22} {'RFL scans':>12} {'Mask scans':>12} "
        f"{'Objects':>12} {'S3 size':>17}")
    log("-" * 80)

    def row(name, stats):
        log(f"{name:<22} {len(stats['reflectance_scans']):>12,} "
            f"{len(stats['mask_scans']):>12,} {stats['objects']:>12,} "
            f"{human_size(stats['bytes']):>17}")

    for collection, stats in sorted(by_collection.items()):
        row(collection, stats)
    log("\nBy acquisition year (timestamps deduplicated across versions)")
    for year, stats in sorted(by_year.items()):
        row(year, stats)

    log("\nOVERALL")
    row("TOTAL", overall)
    log(f"Total unique reflectance scans: {len(overall['reflectance_scans']):,}")
    log(f"Unique scans with masks:        {len(overall['mask_scans']):,}")
    log(f"Total physical protected S3 size: {human_size(overall['bytes'])}")
    log(f"Total NetCDF size:                {human_size(overall['netcdf_bytes'])}")
    for category, size in sorted(categories.items()):
        log(f"{category:<12}: {human_size(size)}")
    log("Storage totals include all selected versions; scan counts deduplicate")
    log("by UTC acquisition timestamp. Public browse buckets are not included.")
    log(f"Unclassified NetCDF objects: {unmatched_nc:,}")
    if unmatched_nc:
        log("WARNING: review unclassified filenames; their bytes are counted,")
        log("but they may represent additional scans not recognized by the parser.")

    (out / "emit_summary.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version", choices=("all", "001", "002"), default="all",
                        help="all = both reflectance versions and both mask collections")
    parser.add_argument("--output", type=Path, default=Path("emit_inventory"))
    parser.add_argument("--s3-only", action="store_true",
                        help="Skip optional CMR granule metadata and geometry harvesting")
    args = parser.parse_args()
    collections = {
        "all": list(COLLECTIONS),
        "001": ["EMITL2ARFL.001", "EMITL2AMASK.002"],
        "002": ["EMITL2ARFL.002", "EMITL2AMASK.003"],
    }[args.version]
    args.output.mkdir(parents=True, exist_ok=True)
    auth = earthaccess.login(persist=True)
    print(f"Bucket: {BUCKET} | Region: {REGION}")
    print("Listing S3 objects; no science file downloads.")
    results = inventory(S3Access(auth), collections, args.output)
    report(*results, args.output)
    if not args.s3_only:
        harvest_cmr(collections, args.output)
    print(f"Completed. Inventory saved in {args.output.resolve()}")


if __name__ == "__main__":
    main()
