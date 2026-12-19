from pyspark.sql import functions as F
from pyspark.sql.window import Window

from storage import export


def silver(spark):
    source = spark.table("lh.go.bronze")
    raw_skills = F.from_json("key_skills", "array<string>")
    skills = F.array_sort(F.array_distinct(F.filter(
        F.transform(raw_skills, lambda x: F.lower(F.trim(x))),
        lambda x: x.isNotNull() & (x != ""))))
    selected = (source.select("vacancy_id", "name", "published_at", "salary",
                              raw_skills.alias("raw_skills"), skills.alias("skills"))
                .where(F.lower("name").rlike("golang|goland") |
                       F.arrays_overlap("skills", F.array(*map(F.lit, ["go", "golang", "goland"])))))
    parsed = (selected
        .withColumn("id", F.expr("try_cast(vacancy_id AS BIGINT)"))
        .withColumn("published_on", F.expr("""
            CASE WHEN published_at RLIKE '^[0-9]{13}$'
                 THEN to_date(timestamp_millis(cast(published_at AS BIGINT)))
                 ELSE try_cast(published_at AS DATE) END"""))
        .withColumn("pay", F.from_json("salary",
                    "struct<from:string,to:string,currency:string,gross:string>"))
        .withColumn("currency", F.upper("pay.currency"))
        .withColumn("low", F.expr("try_cast(pay.from AS DECIMAL(16,2))"))
        .withColumn("high", F.expr("try_cast(pay.to AS DECIMAL(16,2))"))
        .withColumn("gross", F.expr("try_cast(pay.gross AS BOOLEAN)"))
        .withColumn("amount", F.when(F.col("low").isNotNull() & F.col("high").isNotNull(),
                                    (F.col("low") + F.col("high")) / 2)
                    .otherwise(F.coalesce("low", "high"))))
    rates = spark.read.csv("rates.csv", header=True,
                           schema="published_on DATE, currency STRING, rub_per_unit DECIMAL(10,4)")
    paid = (parsed.join(F.broadcast(rates), ["published_on", "currency"], "left")
            .withColumn("rate", F.when(F.col("currency").isin("RUR", "RUB"), 1)
                        .otherwise(F.col("rub_per_unit")))
            .withColumn("net_rub", F.round(F.col("amount") * F.col("rate") *
                        F.when(F.col("gross"), 87).otherwise(100) / 100, 2).cast("decimal(16,2)"))
            .withColumn("copies", F.count("*").over(Window.partitionBy("id"))).cache())
    no_pay = F.col("salary").isNull() | (F.trim("salary") == "")
    checks = {
        # Без идентификатора или названия невозможно однозначно определить вакансию.
        "required_fields": F.col("id").isNotNull() & (F.length(F.trim("name")) > 0),
        # Повторный ID завысил бы число вакансий для каждого сочетания.
        "unique_id": F.col("copies") == 1,
        # Нераспознанная или будущая дата даёт ошибочную месячную партицию.
        "publication_date": F.col("published_on").between(F.lit("2000-01-01").cast("date"), F.current_date()),
        # Отличаем корректный пустой массив от ошибки JSON, исключаем повторы и пустые навыки.
        "skills_array": F.col("raw_skills").isNotNull() &
                        F.forall("skills", lambda x: F.length(x) > 0) &
                        (F.size("skills") == F.size(F.array_distinct("skills"))),
        # Не подменяем ошибку чтения оклада или флага gross отсутствующей зарплатой.
        "salary_fields": no_pay | (F.col("amount").isNotNull() & F.col("gross").isNotNull() &
                         (F.col("pay.from").isNull() | F.col("low").isNotNull()) &
                         (F.col("pay.to").isNull() | F.col("high").isNotNull())),
        # Перепутанные границы диапазона могут выглядеть правдоподобно после усреднения.
        "salary_order": F.col("low").isNull() | F.col("high").isNull() | (F.col("low") <= F.col("high")),
        # Для неизвестной валюты или дня без курса нельзя считать исходную сумму рублями.
        "currency_rate": no_pay | (F.col("rate") > 0),
        # Нулевые, слишком маленькие и неправдоподобно большие суммы искажают медиану.
        "net_range": no_pay | F.col("net_rub").between(10000, 2000000),
    }
    bad = paid.agg(*[F.sum(F.when(expr, 0).otherwise(1)).alias(k)
                     for k, expr in checks.items()]).first().asDict()
    export("quality.csv", ["rule", "failed"], bad.items())
    print("Quality checks (failed rows):")
    for rule, n in bad.items():
        print(f"  {rule:20} {n}")
    if any(v != 0 for v in bad.values()):
        raise ValueError("Invalid silver data, see results/quality.csv")
    clean = paid.select("id", "published_on", "skills", "currency", "low", "high",
                        "gross", "rate", "net_rub")
    clean.createOrReplaceTempView("clean")
    spark.sql("""CREATE TABLE lh.go.silver USING iceberg
                 PARTITIONED BY (months(published_on))
                 TBLPROPERTIES ('format-version'='2')
                 AS SELECT * FROM clean""")
    paid.unpersist()


def stacks(spark):
    from itertools import combinations
    from pyspark.sql.types import ArrayType, StringType

    @F.udf(ArrayType(ArrayType(StringType())))
    def combinations_of_skills(skills):
        return [list(s) for n in (1, 2, 3) for s in combinations(skills, n)]

    expanded = (spark.table("lh.go.silver")
                .select("id", "net_rub", F.explode(combinations_of_skills("skills")).alias("skills")))
    return (expanded.groupBy("skills")
            .agg(F.count("*").alias("vacancies"), F.count("net_rub").alias("paid"),
                 F.median("net_rub").alias("median_raw"))
            .withColumn("n", F.size("skills")))


def gold(spark, aggregates, threshold, initial=False):
    view = aggregates.select("n", "skills", "vacancies", "paid",
        F.when(F.col("paid") >= threshold, F.round("median_raw", 2))
         .cast("decimal(16,2)").alias("median_net"))
    view.createOrReplaceTempView("next_gold")
    if initial:
        spark.sql("""CREATE TABLE lh.go.gold USING iceberg
                     TBLPROPERTIES ('format-version'='2') AS SELECT * FROM next_gold""")
    else:
        spark.sql("INSERT OVERWRITE lh.go.gold SELECT * FROM next_gold")
