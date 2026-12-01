import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import boto3
from botocore.exceptions import ClientError

def _upload_one(s3, bucket, local_path: Path, key: str) -> str:
    """Upload one file unless an object with the same key and size already exists."""
    size = local_path.stat().st_size
    try:
        head = s3.head_object(Bucket=bucket, Key=key)
        if head["ContentLength"] == size:
            return "skipped"
    except ClientError as exc:
        if exc.response["Error"]["Code"] not in (
            "404",
            "NoSuchKey",
            "NotFound",
        ):
            raise
    s3.upload_file(str(local_path), bucket, key)
    return "uploaded"


def upload_to_s3(
    out_dir: Path, bucket, prefix, region, include_individual_files, workers=8
):
    s3 = boto3.client("s3", region_name=region)
    prefix = prefix.strip("/")

    files = []
    for path in out_dir.rglob("*"):
        if not path.is_file():
            continue
        rel = path.relative_to(out_dir)
        if not include_individual_files and rel.parts[0] == "products":
            continue
        key = f"{prefix}/{rel.as_posix()}" if prefix else rel.as_posix()
        files.append((path, key))

    if not files:
        print(f"No files found in {out_dir} to upload.")
        return

    print(f"Uploading {len(files)} files to s3://{bucket}/{prefix} ...")
    counts = {"uploaded": 0, "skipped": 0, "failed": 0}

    def task(item):
        path, key = item
        try:
            return _upload_one(s3, bucket, path, key)
        except Exception as exc:  # keep going; report at the end
            print(f"[fail] {key}: {exc}", file=sys.stderr)
            return "failed"

    with ThreadPoolExecutor(max_workers=workers) as pool:
        for result in pool.map(task, files):
            counts[result] += 1

    print(
        f"S3 upload done: {counts['uploaded']} uploaded, "
        f"{counts['skipped']} already up to date, {counts['failed']} failed."
    )
    if counts["failed"]:
        raise RuntimeError("Some files failed to upload; see errors above.")