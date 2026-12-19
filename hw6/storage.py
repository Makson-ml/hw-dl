import csv
import hashlib
from pathlib import Path

import pyarrow as pa
import pyarrow.csv as pcsv
from pyiceberg.catalog.sql import SqlCatalog
from pyspark.sql import SparkSession

ROOT = Path("/lake")
DB = ROOT / "catalog.sqlite"
WAREHOUSE = (ROOT / "warehouse").as_uri()
OUT = Path("/lab/results")


def catalog():
    return SqlCatalog("lh", uri=f"sqlite:///{DB}", warehouse=WAREHOUSE)


def session():
    spark = (SparkSession.builder.master("local[4]").appName("Go salaries")
             .config("spark.ui.enabled", "false")
             .config("spark.driver.memory", "2g")
             .config("spark.sql.session.timeZone", "Europe/Moscow")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.ui.showConsoleProgress", "false")
             .config("spark.jars", "/opt/iceberg.jar,/opt/sqlite.jar")
             .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
             .config("spark.sql.catalog.lh", "org.apache.iceberg.spark.SparkCatalog")
             .config("spark.sql.catalog.lh.type", "jdbc")
             .config("spark.sql.catalog.lh.uri", f"jdbc:sqlite:{DB}")
             .config("spark.sql.catalog.lh.warehouse", WAREHOUSE)
             .config("spark.sql.catalog.lh.jdbc.schema-version", "V0")
             .config("spark.sql.catalog.lh.cache-enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def bronze(cat, path):
    with path.open(encoding="utf-8", newline="") as f:
        columns = next(csv.reader(f))
    batch = pcsv.read_csv(
        path, parse_options=pcsv.ParseOptions(newlines_in_values=True),
        convert_options=pcsv.ConvertOptions(column_types={k: pa.string() for k in columns},
                                             strings_can_be_null=False))
    with path.open("rb") as f:
        print("CSV sha256:", hashlib.file_digest(f, "sha256").hexdigest())
    cat.create_namespace("go")
    tab = cat.create_table("go.bronze", schema=batch.schema,
                           properties={"format-version": "2", "write.format.default": "parquet"})
    tab.append(batch)
    print(f"Bronze: {batch.num_rows} rows, {batch.num_columns} string columns, Parquet")
    return batch.num_rows


def export(name, columns, rows):
    with (OUT / name).open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream, lineterminator="\n")
        writer.writerow(columns)
        writer.writerows(rows)
