import sys
from pathlib import Path

import pyiceberg
import pyspark

from storage import DB, OUT, bronze, catalog, session
from transform import silver, stacks, gold
from compare import summary, check_hw3, compare_pay, versions


def run(spark):
    cat = catalog()
    print("PySpark", pyspark.__version__, "PyIceberg", pyiceberg.__version__)
    print("Catalog:", DB, "Spark master:", spark.sparkContext.master)
    total = bronze(cat, Path("vacancies.csv"))
    raw = spark.table("lh.go.bronze")
    if raw.count() != total or any(t != "string" for _, t in raw.dtypes):
        raise ValueError("Bronze must preserve CSV rows and string types")
    silver(spark)
    print("Silver partition spec:", cat.load_table("go.silver").spec())
    summary(spark)
    values = stacks(spark).cache()
    gold(spark, values, threshold=30, initial=True)
    check_hw3(spark)
    compare_pay(spark)
    table = cat.load_table("go.gold")
    snapshot = table.current_snapshot().snapshot_id
    spark.sql(f"ALTER TABLE lh.go.gold CREATE TAG hw3 AS OF VERSION {snapshot}")
    print("Tag hw3 created. Recomputing with threshold=10")
    gold(spark, values, threshold=10)
    values.unpersist()
    versions(spark, cat)


if __name__ == "__main__":
    OUT.mkdir(exist_ok=True)
    read_only = "--verify" in sys.argv
    if DB.exists() != read_only:
        raise SystemExit("Use an empty /lake for a run or an existing /lake for --verify")
    spark = session()
    try:
        if read_only:
            cat = catalog()
            print("Silver rows:", cat.load_table("go.silver").scan().to_arrow().num_rows)
            versions(spark, cat, save=False)
        else:
            run(spark)
        print("OK")
    finally:
        spark.stop()
