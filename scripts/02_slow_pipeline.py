"""
  SLOW BASELINE — intentional anti-patterns.

  Use case: Compute daily fund NAV (sum of market_value_usd × FX) per (fund, date),
  plus rank top funds within each domicile. Banking equivalent: daily customer
  balances aggregated by region.

  Anti-patterns:
    1. CSV reads with schema inference (slow)
    2. No broadcast on small dims (sort-merge for all)
    3. groupBy on skewed fund_id
    4. Window function on low-cardinality column
    5. AQE off
    6. Auto-broadcast off
    7. Too many output files
"""

import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

def get_spark():
    return (
        SparkSession.builder.appName("SLOW_PIPELINE")
        .master("local[*]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "200")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
        .getOrCreate()
            
    )
    
def run_slow(spark):
    print("=" * 60)
    print("SLOW BASELINE - START")
    print("=" * 60)
    start = time.time()
    
    # 1. CSV with schema inference
    holdings = spark.read.option("header", "true").option("inferSchema", "true")\
    .csv("data/fund_holdings_csv")
    funds = spark.read.parquet("data/funds")
    assets = spark.read.parquet("data/assets")
    fx = spark.read.parquet("data/fx_rates")
    
    # 2. Join without broadcast - sort merge for all (heavy shuffle)
    enriched = (
        holdings
        .join(funds, on="fund_id", how="left")
        .join(assets, on="asset_id", how="left")
        .join(fx, (holdings["currency"] == fx["currency"])
              & (holdings["holding_date"] == fx["rate_date"]),
              how="left"
        )
        .withColumn(
            "market_value_usd_adj",
            F.col("market_value_usd") * F.coalesce(F.col("usd_rate"), F.lit(1.0))
        )
    )
    
    # 3. Group by on skewed fund_id (5 funds have 90% rows)
    daily_nav = (
        enriched.groupBy(
            "holding_date", "fund_id", "domicile"
        ).agg(
            F.sum("market_value_usd_adj").alias("nav_usd"),
            F.count("*").alias("position_count"),
            F.avg("market_value_usd_adj").alias("avg_position_size"),
        )
    )
    
    # 4. Window on LOW cardinality (8 domiciles -> huge tasks)
    w = Window.partitionBy("domicile").orderBy(F.col("nav_usd").desc())
    ranked = daily_nav.withColumn("rank_in_domicile", F.row_number().over(w))
    
    top = ranked.filter(F.col("rank_in_domicile") <= 50)
    
    # 5. Write partitioned poorly, lots of small files
    top.write.mode("overwrite")\
        .partitionBy("domicile")\
        .parquet("data/output/slow")
        
    duration = time.time() - start
    print(f"\nSLOW runtime: {duration:.1f}s ({duration/60:.1f} min)")
    print("Spark UI: http://localhost:4040 -> examine the Stages and SQL tabs")
    print("Press ENTER when done examining UI......")
    input()
    return duration

if __name__ == "__main__":
    spark = get_spark()
    print(type(spark))
    run_slow(spark)
    spark.stop()
    
    
