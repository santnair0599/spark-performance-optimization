"""
OPTIMIZED pipeline - same business logic, 5-10x faster

Optimizations applied:
1. Parquet read with explicit schema
2. Predicate pushdown / filter early
3. Broadcast hints on small dimensions
4. Salt key for skewed fund_id
5. Window function on higher-cardinality partition
6. AQE enabled
7. Coalesce before write
"""

import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    DoubleType,
    StringType,
    DateType,
    LongType,
)


def get_spark():
    return (
        SparkSession.builder
        .appName("OPTIMIZED_PIPELINE")
        .master("local[*]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "200")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.autoBroadcastJoinThreshold", "100MB")
        .getOrCreate()
    )


def run_optimized(spark):
    print("=" * 60)
    print("OPTIMIZED PIPELINE - START")
    print("=" * 60)

    start = time.time()

    # 1. Parquet read with explicit schema
    holdings_schema = StructType([
        StructField("holding_id", LongType(), False),
        StructField("fund_id", IntegerType(), False),
        StructField("asset_id", IntegerType(), False),
        StructField("holding_date", DateType(), False),
        StructField("currency", StringType(), False),
        StructField("quantity", DoubleType(), False),
        StructField("market_price_usd", DoubleType(), False),
        StructField("market_value_usd", DoubleType(), False),
    ])

    holdings = (
        spark.read
        .schema(holdings_schema)
        .parquet("data/fund_holdings_parquet")
        # Predicate pushdown: filter early
        .filter(F.col("holding_date") >= F.lit("2024-06-01"))
        # Column pruning: read only required columns
        .select(
            "holding_id",
            "fund_id",
            "asset_id",
            "holding_date",
            "currency",
            "market_value_usd",
        )
        .alias("h")
    )

    funds = spark.read.parquet("data/funds").alias("f")

    # Drop duplicate currency column from assets to avoid ambiguity with holdings.currency
    assets = (
        spark.read
        .parquet("data/assets")
        .drop("currency")
        .alias("a")
    )

    fx = spark.read.parquet("data/fx_rates").alias("fx")

    # 2. Explicit broadcast joins on small dimensions
    enriched = (
        holdings
        .join(
            F.broadcast(funds),
            on="fund_id",
            how="left"
        )
        .join(
            F.broadcast(assets),
            on="asset_id",
            how="left"
        )
        .join(
            F.broadcast(fx),
            (F.col("h.currency") == F.col("fx.currency")) &
            (F.col("h.holding_date") == F.col("fx.rate_date")),
            how="left"
        )
        .withColumn(
            "market_value_usd_adj",
            F.col("h.market_value_usd") * F.coalesce(F.col("fx.usd_rate"), F.lit(1.0))
        )
    )

    # Optional check during testing
    # enriched.printSchema()

    # 3. Salt skewed fund_id
    # Assumption: fund_id 1-4 are hot/skewed funds.
    # This creates salt buckets from 0 to 49.
    enriched_salted = enriched.withColumn(
        "_salt",
        F.when(
            F.col("fund_id") < 5,
            (F.rand() * 50).cast("int")
        ).otherwise(F.lit(0))
    )

    # 4. Two-stage aggregation to reduce skew impact
    stage1 = (
        enriched_salted
        .groupBy(
            "holding_date",
            "fund_id",
            "domicile",
            "_salt"
        )
        .agg(
            F.sum("market_value_usd_adj").alias("partial_nav"),
            F.count("*").alias("partial_count"),
        )
    )

    daily_nav = (
        stage1
        .groupBy(
            "holding_date",
            "fund_id",
            "domicile"
        )
        .agg(
            F.sum("partial_nav").alias("nav_usd"),
            F.sum("partial_count").alias("position_count"),
        )
        .withColumn(
            "avg_position_size",
            F.col("nav_usd") / F.col("position_count")
        )
    )

    # 5. Window with higher-cardinality partition: domicile + holding_date
    w = (
        Window
        .partitionBy("domicile", "holding_date")
        .orderBy(F.col("nav_usd").desc())
    )

    ranked = daily_nav.withColumn(
        "rank_in_day",
        F.row_number().over(w)
    )

    top = ranked.filter(F.col("rank_in_day") <= 50)

    # Optional: print plan to confirm BroadcastHashJoin, HashAggregate, Window
    top.explain(True)

    # 6. Coalesce before write to control small files
    (
        top
        .coalesce(8)
        .write
        .mode("overwrite")
        .partitionBy("domicile")
        .parquet("data/output/optimized")
    )

    duration = time.time() - start

    print(f"\nOptimized runtime: {duration:.1f}s ({duration / 60:.1f} min)")
    print("Spark UI: http://localhost:4040 -> compare to slow")
    print("Press Enter when done examining UI...")
    input()

    return duration


if __name__ == "__main__":
    spark = get_spark()
    run_optimized(spark)
    spark.stop()