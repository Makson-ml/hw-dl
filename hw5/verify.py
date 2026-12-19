"""Compare every pair and the stable HW3 ranking; no credentials required."""
import json
from pathlib import Path
from collections import Counter

ROOT = Path(__file__).resolve().parent
RESULTS = ROOT / "results"


def read(path):
    return json.loads(path.read_text(encoding="utf-8"))


def verify():
    ref = {k: v for k, v in read(ROOT.parent / "hw3/mr_results.json").items()
           if k.startswith("P|")}
    top = Counter(ref).most_common(10)
    for name in ("single", "parallel"):
        data = read(RESULTS / f"{name}.json")
        actual = data["pairs"]
        if data["rows"] != 10000 or actual != ref or Counter(actual).most_common(10) != top:
            raise ValueError(f"{name}: results differ from HW3")
        print(f"{name}: rows={data['rows']} unique={len(actual)} "
              f"sum={sum(actual.values())} all_pairs=PASS top10=PASS")
    table = [{"rank": i, "pair": k[2:].split(","), "count": v}
             for i, (k, v) in enumerate(top, 1)]
    for row in table:
        print(f"{row['rank']:2}  {', '.join(row['pair']):25} {row['count']:3}")
    (RESULTS / "top10.json").write_text(json.dumps(table, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    verify()
