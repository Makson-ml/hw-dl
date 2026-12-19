import csv
import json
import sys
from collections import Counter, defaultdict
from itertools import combinations
from pathlib import Path
from statistics import median, mean

cities = ["Москва", "Санкт-Петербург", "Краснодар"]
pay = defaultdict(list)
groups = defaultdict(list)
with Path(sys.argv[1]).open(encoding="utf-8") as file:
    for line in file:
        vacancy = json.loads(line)
        raw = vacancy.get("key_skills")
        items = raw if isinstance(raw, list) else [raw]
        skills = sorted({str(s).lower().strip() for s in items if s and str(s).strip()})
        name = (vacancy.get("name") or "").lower()
        if "golang" not in name and "goland" not in name and not set(skills) & {"go", "golang", "goland"}:
            continue
        salary = vacancy.get("salary") or {}
        bounds = [int(salary[k]) for k in ("from", "to") if salary.get(k) is not None]
        value = mean(bounds) if bounds and salary.get("currency") == "RUR" else None
        groups[vacancy["area"]["name"]].append((skills, value))
        if value is not None:
            for n in (1, 2, 3):
                for stack in combinations(skills, n):
                    pay[stack].append(value)

with open("salary_stacks.csv", "w", encoding="utf-8", newline="") as out:
    table = csv.writer(out)
    table.writerow(["skills", "n", "base", "base_n", "base_rur", "median_rur", "diff_rur"])
    for stack, values in sorted(pay.items()):
        if len(stack) < 2 or len(values) < 3:
            continue
        base = min(stack, key=lambda skill: (-len(pay[skill,]), skill))
        reference = median(pay[base,])
        table.writerow([" + ".join(stack), len(values), base, len(pay[base,]), reference,
                        median(values), median(values) - reference])

with open("regional_stacks.csv", "w", encoding="utf-8", newline="") as out:
    table = csv.writer(out)
    table.writerow(["city", "total", "rur_n", "median_rur", "mean_rur", "size", "top", "count"])
    for city in cities:
        selected = groups[city]
        wages = [wage for _, wage in selected if wage is not None]
        for n in (1, 2, 3):
            counts = Counter(t for skills, _ in selected for t in combinations(skills, n))
            highest = max(counts.values(), default=0)
            for stack in sorted(counts):
                if counts[stack] == highest:
                    table.writerow([city, len(selected), len(wages), median(wages), round(mean(wages), 2),
                                    n, " + ".join(stack), counts[stack]])
