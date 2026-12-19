import csv
import json
from decimal import Decimal
from pathlib import Path

from storage import export


def query(spark, text, file=None):
    df = spark.sql(text)
    rows = df.collect()
    if file:
        export(file, df.columns, rows)
    print(" | ".join(df.columns))
    for row in rows:
        print(" | ".join("NULL" if v is None else str(v) for v in row))
    return rows


def summary(spark):
    print("Silver by month (Spark SQL)")
    query(spark, """SELECT date_format(add_months(DATE '1970-01-01', partition.published_on_month),
                            'yyyy-MM') AS month, file_count, record_count
                    FROM lh.go.silver.partitions ORDER BY partition""", "partitions.csv")
    query(spark, """SELECT count(*) AS go_rows, count(DISTINCT id) AS unique_ids,
                    count_if(size(skills)=0) AS no_skills, count(net_rub) AS with_pay,
                    count_if(gross) AS gross, count_if(currency IN ('USD','EUR')) AS fx
                    FROM lh.go.silver""", "silver.csv")
    query(spark, """SELECT published_on, currency, low, high, gross, rate, net_rub
                    FROM lh.go.silver WHERE gross OR currency IN ('USD','EUR')
                    ORDER BY published_on""", "conversion.csv")


def key(n, skills):
    return "SPT"[n - 1] + "|" + ",".join(skills)


def check_hw3(spark):
    reference = json.loads(Path("/hw3/mr_results.json").read_text(encoding="utf-8"))
    data = spark.sql("SELECT * FROM lh.go.gold").collect()
    rows = {key(r.n, r.skills): r for r in data}
    actual = {k: v.vacancies for k, v in rows.items()}
    if len(actual) != len(data) or actual != reference:
        raise ValueError(f"Different HW3 counts: {len(actual.items() ^ reference.items())}")
    if any((r.paid >= 30) != (r.median_net is not None) for r in data):
        raise ValueError("Invalid 30 threshold")
    print("HW3: exact match on all", len(rows), "keys")
    output = []
    order = {k: i for i, k in enumerate(reference)}
    for n, letter in enumerate("SPT", 1):
        keys = [k for k in rows if k.startswith(letter + "|")]
        top = sorted(keys, key=lambda k: (-actual[k], order[k]))[:10]
        expected = sorted((k for k in reference if k.startswith(letter + "|")),
                          key=lambda k: -reference[k])[:10]
        if top != expected:
            raise ValueError(f"Different top-10: {n}")
        print(f"n={n} stacks={len(keys)} occurrences={sum(actual[k] for k in keys)} top10=10/10")
        for i, k in enumerate(top, 1):
            output.append([n, i, k[2:], reference[k], actual[k], rows[k].paid, rows[k].median_net])
            print(f"{i:2}  {k[2:]:36} {actual[k]:3}  paid={rows[k].paid}")
    export("top10.csv", ["n", "rank", "stack", "hw3", "gold", "paid", "median_30"], output)


def compare_pay(spark):
    baseline = {}
    with Path("/hw3/salary_stacks.csv").open(encoding="utf-8") as file:
        for r in csv.DictReader(file):
            baseline[tuple(r["skills"].split(" + "))] = (int(r["n"]), Decimal(r["median_rur"]))
    rows = spark.sql("""
        WITH exploded AS (
          SELECT id, net_rub, currency, coalesce((low+high)/2,low,high) AS orig,
                 skills AS available
          FROM lh.go.silver WHERE net_rub IS NOT NULL
        )
        SELECT g.skills, count_if(s.currency='RUR') AS rur_count,
               median(IF(s.currency='RUR',s.orig,NULL)) AS hw3_median,
               median(s.net_rub) AS net_unmasked, g.median_net AS published
        FROM lh.go.gold g JOIN exploded s
          ON size(array_except(g.skills,s.available))=0
        WHERE g.n IN (2,3) AND g.paid>=3
        GROUP BY g.skills, g.median_net HAVING count_if(s.currency='RUR')>=3
        ORDER BY g.skills
    """).collect()
    actual = {tuple(r.skills): (r.rur_count, Decimal(str(r.hw3_median))) for r in rows}
    if actual != baseline:
        raise ValueError("Difference when reconstructing HW3 salary rules")
    print(f"HW3 salary: {len(rows)}/{len(baseline)} groups match under original rules")
    export("salary_check.csv", ["stack", "rur_count", "hw3_rur", "silver_hw3_rule",
                               "net_before_threshold", "gold_30"],
           [(" + ".join(r.skills), r.rur_count, baseline[tuple(r.skills)][1],
             r.hw3_median, r.net_unmasked, r.published) for r in rows])


def versions(spark, cat, save=True):
    tab = cat.load_table("go.gold")
    old = tab.snapshot_by_name("hw3")
    new = tab.current_snapshot()
    if not old or new.parent_snapshot_id != old.snapshot_id:
        raise ValueError("Unexpected snapshot lineage")
    print("Spark SQL: lh.go.gold.snapshots")
    query(spark, """SELECT committed_at, snapshot_id, parent_id, operation
                    FROM lh.go.gold.snapshots ORDER BY committed_at""",
          "snapshots.csv" if save else None)
    query(spark, "SELECT name, type, snapshot_id FROM lh.go.gold.refs ORDER BY name",
          "refs.csv" if save else None)
    spark.sql("SELECT * FROM lh.go.gold VERSION AS OF 'hw3'").createOrReplaceTempView("before")
    print("Spark SQL: VERSION AS OF 'hw3' vs current")
    query(spark, """SELECT n, max(paid) AS max_paid, sum(vacancies) AS occurrences
                    FROM lh.go.gold GROUP BY n ORDER BY n""", "coverage.csv" if save else None)
    rows = query(spark, """
        SELECT coalesce(a.n,b.n) AS n, count(*) AS stacks,
               count(a.median_net) AS shown_30, count(b.median_net) AS shown_10,
               count_if(NOT(a.median_net <=> b.median_net)) AS changed,
               count_if(NOT(a.vacancies <=> b.vacancies) OR NOT(a.paid <=> b.paid)) AS mismatches,
               count_if((a.paid>=30) != (a.median_net IS NOT NULL) OR
                        (b.paid>=10) != (b.median_net IS NOT NULL)) AS invalid
        FROM before a FULL JOIN lh.go.gold b ON a.n=b.n AND a.skills=b.skills
        GROUP BY coalesce(a.n,b.n) ORDER BY n""", "versions.csv" if save else None)
    if any(r.mismatches or r.invalid for r in rows):
        raise ValueError("Invalid comparison")
    query(spark, """
        SELECT array_join(a.skills, ' + ') AS stack, b.vacancies, b.paid,
               a.median_net AS median_30, b.median_net AS median_10
        FROM before a JOIN lh.go.gold b ON a.n=b.n AND a.skills=b.skills
        WHERE NOT(a.median_net <=> b.median_net) ORDER BY b.paid DESC, stack""",
          "changed.csv" if save else None)
    for label, snap in (("hw3", old), ("main", new)):
        data = tab.scan(snapshot_id=snap.snapshot_id).to_arrow()
        print(f"PyIceberg {label}: rows={data.num_rows}, medians={data.num_rows-data['median_net'].null_count}")
        expected = sum(r.shown_30 if label == "hw3" else r.shown_10 for r in rows)
        if (data.num_rows != sum(r.stacks for r in rows) or
                data.num_rows - data["median_net"].null_count != expected):
            raise ValueError("Spark and PyIceberg counts differ")
