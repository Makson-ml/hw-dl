import csv
import hashlib
import json
import sys
from pathlib import Path


def records(source):
    if source.is_dir():
        for path in sorted(source.glob("*.json")):
            obj = json.loads(path.read_text(encoding="utf-8"))
            yield from obj if isinstance(obj, list) else [obj]
    else:
        with source.open(encoding="utf-8") as file:
            for line in file:
                if line.strip():
                    yield json.loads(line)


def as_text(value):
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def prepare(source, target):
    columns = sorted({key for row in records(source) for key in row})
    if not columns:
        raise ValueError(f"No records in {source}")
    with target.open("w", encoding="utf-8", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=columns, lineterminator="\n")
        writer.writeheader()
        for count, row in enumerate(records(source), 1):
            writer.writerow({k: as_text(v) for k, v in row.items()})
    with target.open("rb") as f:
        print(f"CSV rows={count} columns={len(columns)} bytes={target.stat().st_size}")
        print("SHA256", hashlib.file_digest(f, "sha256").hexdigest())


if __name__ == "__main__":
    prepare(Path(sys.argv[1]), Path(__file__).with_name("vacancies.csv"))
