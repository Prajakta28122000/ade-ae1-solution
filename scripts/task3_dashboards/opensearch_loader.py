#!/usr/bin/env python3
"""AE1 Task 3 — OpenSearch loader (run ON the EC2 OpenSearch instance)."""
import io
import json
import boto3
import pandas as pd
import requests

BUCKET = "ade-ae1-task1-data-lake"
OS_URL = "http://localhost:9200"

DATASETS = [
    ("processed/crossref_summary/",   "crossref-summary",   ["year", "type"]),
    ("processed/collisions_summary/", "collisions-summary", ["year", "area_name"]),
    ("processed/collisions_by_hour/", "collisions-by-hour", ["hour_of_day"]),
    ("processed/collisions_by_demographic/", "collisions-by-demographic", ["victim_sex", "age_band"]),
    ("processed/collisions_spatial/", "collisions-spatial", ["area_name"]),
]

s3 = boto3.client("s3")


def read_parquet_prefix(prefix):
    frames = []
    resp = s3.list_objects_v2(Bucket=BUCKET, Prefix=prefix)
    for obj in resp.get("Contents", []):
        key = obj["Key"]
        if key.endswith("/") or obj["Size"] == 0:
            continue
        body = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        frames.append(pd.read_parquet(io.BytesIO(body)))
    if not frames:
        raise RuntimeError(f"No parquet found under s3://{BUCKET}/{prefix}")
    return pd.concat(frames, ignore_index=True)


def to_bulk(df, index, id_fields):
    lines = []
    for _, row in df.iterrows():
        doc = {k: (None if pd.isna(v) else v) for k, v in row.to_dict().items()}
        doc_id = "-".join(str(doc[f]) for f in id_fields)
        lines.append(json.dumps({"index": {"_index": index, "_id": doc_id}}))
        lines.append(json.dumps(doc))
    return "\n".join(lines) + "\n"


def load(index, bulk_body):
    requests.delete(f"{OS_URL}/{index}")
    requests.put(f"{OS_URL}/{index}")
    r = requests.post(
        f"{OS_URL}/_bulk?refresh=true",
        data=bulk_body,
        headers={"Content-Type": "application/x-ndjson"},
    )
    r.raise_for_status()
    errors = r.json().get("errors")
    count = requests.get(f"{OS_URL}/{index}/_count").json()["count"]
    print(f"  {index}: loaded {count} docs (bulk errors={errors})")


def main():
    for prefix, index, id_fields in DATASETS:
        print(f"Processing {index} ...")
        df = read_parquet_prefix(prefix)
        bulk = to_bulk(df, index, id_fields)
        load(index, bulk)
    print("Done. Now create index patterns in Dashboards (:5601).")


if __name__ == "__main__":
    main()
