"""Run the original HW3 mapper on records assigned by starting byte."""
import hashlib
import json
import os
import resource
import sys
import time
from collections import Counter
from contextlib import closing
from pathlib import Path

import boto3
from hw3 import mapper

BUCKET = "hh-lake"
KEY = "vacancies.jsonl"
MIB = 1024 ** 2


def records(client, size, etag, start, stop):
    # Include the preceding byte. Discard a partial first line even if
    # the boundary falls in the middle of a UTF-8 character or CRLF.
    offset = max(0, start - 1)
    if start >= stop:
        return
    response = client.get_object(Bucket=BUCKET, Key=KEY, IfMatch=etag,
                                 Range=f"bytes={offset}-{size - 1}")
    with closing(response["Body"]) as body:
        for line in body.iter_lines(chunk_size=65536, keepends=True):
            if offset >= stop:
                break
            if offset >= start:
                yield line
            offset += len(line)


def calculate(client, size, etag, index, parts):
    start, stop = size * index // parts, size * (index + 1) // parts
    print(f"index={index} range=[{start},{stop})")
    pairs = Counter()
    rows = 0
    for line in records(client, size, etag, start, stop):
        rows += 1
        for (kind, skills), count in mapper(line.decode("utf-8")).items():
            if kind == "P":
                pairs["P|" + ",".join(skills)] += count
    return {"index": index, "etag": etag, "rows": rows, "pairs": pairs}


def merge(client, parts, etag):
    pairs = Counter()
    rows = 0
    for i in range(parts):
        part = client.get_object(Bucket=BUCKET, Key=f"parts/{i}.json")
        data = json.loads(part["Body"].read())
        if data["index"] != i or data["etag"] != etag:
            raise ValueError(f"Stale part {i}")
        pairs.update(data["pairs"])
        rows += data["rows"]
    return {"etag": etag, "rows": rows, "pairs": pairs}


def main(mode):
    started = time.monotonic()
    endpoint = os.environ["S3_ENDPOINT"]
    print(f"mode={mode} endpoint={endpoint} object=s3://{BUCKET}/{KEY}")
    client = boto3.client("s3", endpoint_url=endpoint, region_name="us-east-1")
    head = client.head_object(Bucket=BUCKET, Key=KEY)
    size, etag = head["ContentLength"], head["ETag"]
    print(f"bytes={size} etag={etag}")
    parts = int(os.getenv("PARTS", "1"))
    if mode == "reduce":
        data = merge(client, parts, etag)
        key = "parallel.json"
    else:
        index = int(os.getenv("JOB_COMPLETION_INDEX", "0"))
        data = calculate(client, size, etag, index, parts)
        key = f"parts/{index}.json" if mode == "map" else f"{mode}.json"
    raw = json.dumps(data, ensure_ascii=False).encode()
    client.put_object(Bucket=BUCKET, Key=key, Body=raw)
    pairs = data["pairs"]
    print(f"output={key} rows={data['rows']} unique={len(pairs)} sum={sum(pairs.values())}")
    print("sha256=" + hashlib.sha256(raw).hexdigest())
    if mode != "map":
        for name, count in pairs.most_common(10):
            print(f"{count:3}  {name}")
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
    peak = Path("/sys/fs/cgroup/memory.peak")
    print(f"elapsed_s={time.monotonic()-started:.3f} rss_MiB={rss:.2f}")
    if peak.exists():
        print(f"cgroup_peak_MiB={int(peak.read_text()) / MIB:.3f}")


if __name__ == "__main__":
    main(sys.argv[1])
