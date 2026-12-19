"""Rebuild the JSONL object as in hw3/01_upload_to_s3.py (Windows CRLF)."""
import hashlib
import json
import sys
from pathlib import Path


def prepare(folder, destination):
    files = sorted(folder.glob("*.json"))
    if not files:
        raise ValueError(f"No JSON files in {folder}")
    rows = 0
    digest = hashlib.sha256()
    with destination.open("wb") as stream:
        for path in files:
            data = json.loads(path.read_text(encoding="utf-8"))
            for record in data if isinstance(data, list) else [data]:
                line = (json.dumps(record, ensure_ascii=False) + "\r\n").encode()
                stream.write(line)
                digest.update(line)
                rows += 1
    print(f"files={len(files)} rows={rows} bytes={destination.stat().st_size}")
    print(f"sha256={digest.hexdigest()}")


if __name__ == "__main__":
    prepare(Path(sys.argv[1]), Path("vacancies.jsonl"))
