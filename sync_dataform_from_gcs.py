#!/usr/bin/env python3
"""
Dataform Definition Synchronizer from GCS

Scans gs://la28-demo2 for folders and Parquet files, automatically generating
corresponding Dataform SQLX operation files in definitions/<folder>/<table_name>.sqlx.
"""

import argparse
import os
import re
import sys
from pathlib import Path
from typing import Dict, List, Tuple

from google.cloud import storage

SQLX_TEMPLATE = """config {{
  type: "operations",
  hasOutput: true,
  schema: "{dataset_name}",
  name: "{table_name}",
  description: "Ingests all Parquet files from {gcs_uri} into {table_name}",
  tags: ["la28_ingestion", "{tag_name}"]
}}

-- Step 1: Ensure destination dataset exists in the designated BigQuery region
CREATE SCHEMA IF NOT EXISTS `${{self().database}}.${{self().schema}}`
OPTIONS (
  location = '{bq_location}',
  description = 'LA28 {dataset_name} dataset provisioned by Dataform'
);

-- Step 2: Ingest all Parquet files under the folder with schema auto-detection
LOAD DATA OVERWRITE ${{self()}}
FROM FILES (
  format = 'PARQUET',
  uris = ['{gcs_uri}']
);
"""


def sanitize_name(name: str) -> str:
    sanitized = re.sub(r"[^a-zA-Z0-9_]", "_", name.strip())
    sanitized = re.sub(r"_+", "_", sanitized).strip("_")
    return sanitized or "unnamed"


def sync_definitions(
    bucket_name: str,
    project_id: str,
    bq_location: str,
    definitions_dir: Path,
    use_wildcard: bool = True
):
    print(f"Connecting to GCS bucket gs://{bucket_name}...")
    client = storage.Client(project=project_id) if project_id else storage.Client()
    bucket = client.bucket(bucket_name)

    folder_files: Dict[str, List[Tuple[str, str]]] = {}
    for blob in bucket.list_blobs():
        if not blob.name.lower().endswith(".parquet"):
            continue
        parts = blob.name.strip().split("/")
        if len(parts) > 1:
            folder = parts[0]
            filename = parts[-1]
        else:
            folder = "default"
            filename = parts[0]
            
        table_stem = re.sub(r"\.parquet$", "", filename, flags=re.IGNORECASE)
        gcs_uri = f"gs://{bucket_name}/{blob.name}"

        folder_files.setdefault(folder, []).append((table_stem, gcs_uri))

    total_created = 0
    for folder, files in folder_files.items():
        dataset_name = sanitize_name(folder)
        folder_dir = definitions_dir / dataset_name
        folder_dir.mkdir(parents=True, exist_ok=True)

        for table_stem, raw_gcs_uri in files:
            table_name = sanitize_name(table_stem)
            sqlx_file = folder_dir / f"{table_name}.sqlx"

            # Use folder-level wildcard if requested to load all parquet files under the folder
            gcs_uri = f"gs://{bucket_name}/{folder}/*.parquet" if use_wildcard else raw_gcs_uri

            content = SQLX_TEMPLATE.format(
                dataset_name=dataset_name,
                table_name=table_name,
                gcs_uri=gcs_uri,
                tag_name=dataset_name.lower(),
                bq_location=bq_location,
            )

            with open(sqlx_file, "w", encoding="utf-8") as f:
                f.write(content)

            print(f"  [+] Wrote {sqlx_file.relative_to(definitions_dir.parent)}")
            total_created += 1

    print(f"\nSuccessfully synchronized {total_created} Dataform SQLX definition(s) across {len(folder_files)} dataset(s).")


def main():
    parser = argparse.ArgumentParser(description="Sync Dataform SQLX files with GCS Parquet folder structure.")
    parser.add_argument("--bucket", default="la28-demo2", help="GCS Bucket name")
    parser.add_argument("--project-id", default="outwaterdemo-da1", help="GCP Project ID")
    parser.add_argument("--location", default="US", help="BigQuery Location")
    parser.add_argument(
        "--definitions-dir",
        default=str(Path(__file__).parent / "definitions"),
        help="Path to Dataform definitions directory"
    )

    parser.add_argument(
        "--no-wildcard", 
        dest="use_wildcard", 
        action="store_false", 
        help="Use exact single-file URI instead of folder wildcard (*.parquet)"
    )
    parser.set_defaults(use_wildcard=True)

    args = parser.parse_args()
    sync_definitions(
        bucket_name=args.bucket,
        project_id=args.project_id,
        bq_location=args.location,
        definitions_dir=Path(args.definitions_dir),
        use_wildcard=args.use_wildcard
    )


if __name__ == "__main__":
    main()
