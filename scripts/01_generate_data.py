"""
  Generate synthetic Dubai Holding Investment-style data with intentional performance problems.

  Banking equivalents:
    fund_holdings → daily account balances / transactions
    deals         → transaction ledger
    funds         → customer master
    assets        → product master
    fx_rates      → exchange rate dim
    fund_managers → relationship manager dim
"""

import os
import random
from datetime import datetime, timedelta
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, IntegerType, DoubleType,
    StringType, TimestampType, LongType, DateType
)

NUM_HOLDINGS = 50_000_000          # reduce to 5M if laptop limited
NUM_DEALS = 5_000_000
NUM_FUNDS = 200
NUM_ASSETS = 500_000
NUM_BRANCHES = 1000                 # branches not used here, kept for parity
HOT_FUNDS = list(range(5))          # 5 mega-funds get 90% of holdings (SKEW)

ASSET_CLASSES = [
    "PUBLIC_EQUITY", "PRIVATE_EQUITY", "REAL_ESTATE",
    "FIXED_INCOME", "INFRASTRUCTURE", "HEDGE_FUND"
]
COUNTRIES = ["AE", "SA", "QA", "KW", "BH", "OM", "US", "UK"]
CURRENCIES = ["AED", "USD", "EUR", "GBP", "SAR"]


def get_spark():
    return (
        SparkSession.builder
        .appName("DataGen_Investment")
        .master("local[*]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "200")
        .getOrCreate()
    )


# -------- Dimensions --------

def gen_funds(spark):
    print("Generating funds dim...")
    funds = []
    for i in range(NUM_FUNDS):
        funds.append((
            i,
            f"DH_Fund_{i:04d}",
            random.choice(ASSET_CLASSES),
            random.choice(COUNTRIES),
            random.choice(CURRENCIES),
            random.randint(2010, 2024),                           # vintage_year
            round(random.uniform(50_000_000, 5_000_000_000), 2),  # AUM
            random.choice(["OPEN_ENDED", "CLOSED_ENDED"]),
            random.randint(0, 99),                                 # manager_id
        ))
    schema = StructType([
        StructField("fund_id",        IntegerType(), False),
        StructField("fund_name",      StringType(),  False),
        StructField("asset_class",    StringType(),  False),
        StructField("domicile",       StringType(),  False),
        StructField("base_currency",  StringType(),  False),
        StructField("vintage_year",   IntegerType(), False),
        StructField("aum_usd",        DoubleType(),  False),
        StructField("structure",      StringType(),  False),
        StructField("manager_id",     IntegerType(), False),
    ])
    spark.createDataFrame(funds, schema).write.mode("overwrite").parquet("data/funds")
    print(f"  ✓ {NUM_FUNDS} funds")


def gen_assets(spark):
    print("Generating assets dim...")
    assets = []
    for i in range(NUM_ASSETS):
        assets.append((
            i,
            f"ASSET_{i:06d}",
            random.choice(ASSET_CLASSES),
            random.choice(COUNTRIES),
            random.choice(CURRENCIES),
            random.choice(["LISTED", "PRIVATE", "ALTERNATIVE"]),
            random.choice(["FINANCIALS", "REAL_ESTATE", "TECH",
                           "ENERGY", "HEALTHCARE", "INFRASTRUCTURE"]),
        ))
    schema = StructType([
        StructField("asset_id",      IntegerType(), False),
        StructField("asset_ticker",  StringType(),  False),
        StructField("asset_class",   StringType(),  False),
        StructField("country",       StringType(),  False),
        StructField("currency",      StringType(),  False),
        StructField("listing_type",  StringType(),  False),
        StructField("sector",        StringType(),  False),
    ])
    spark.createDataFrame(assets, schema).write.mode("overwrite").parquet("data/assets")
    print(f"  ✓ {NUM_ASSETS:,} assets")


def gen_fund_managers(spark):
    print("Generating fund managers dim...")
    mgrs = [
        (i,
        f"Manager_{i:03d}",
        random.choice(["Internal", "External", "Advisory"]))
        for i in range(100)
    ]
    spark.createDataFrame(mgrs, ["manager_id", "manager_name", "manager_type"]) \
        .write.mode("overwrite").parquet("data/fund_managers")
    print(f"  ✓ 100 managers")


def gen_fx_rates(spark):
    print("Generating fx_rates dim...")
    fx = []
    start = datetime(2024, 1, 1)
    for d in range(365 * 2):                   # 2 years of daily rates
        date = start + timedelta(days=d)
        for ccy in CURRENCIES:
            if ccy == "USD":
                rate = 1.0
            else:
                rate = round(random.uniform(0.27, 1.5), 4)
            fx.append((date.date(), ccy, rate))
    schema = StructType([
        StructField("rate_date",   DateType(),   False),
        StructField("currency",    StringType(), False),
        StructField("usd_rate",    DoubleType(), False),
    ])
    spark.createDataFrame(fx, schema).write.mode("overwrite").parquet("data/fx_rates")
    print(f"  ✓ {len(fx):,} fx rates")


# -------- Facts --------

def gen_holdings(spark):
    """
      50M holdings rows.
      SKEW: 90% of rows go to 5 hot funds (HOT_FUNDS).
      Written as CSV with 2000 partitions = small-files problem.
    """
    print(f"Generating {NUM_HOLDINGS:,} holdings (this takes a few minutes)...")
    NUM_PARTS = 200
    rows_per_part = NUM_HOLDINGS // NUM_PARTS

    def gen(pid):
        random.seed(pid)
        start = datetime(2024, 1, 1)
        rows = []
        for i in range(rows_per_part):
            # SKEW: 90% to hot funds
            if random.random() < 0.90:
                fund_id = random.choice(HOT_FUNDS)
            else:
                fund_id = random.randint(5, NUM_FUNDS - 1)

            asset_id = random.randint(0, NUM_ASSETS - 1)
            holding_date = (start + timedelta(days=random.randint(0, 700))).date()

            rows.append((
                pid * rows_per_part + i,                  # holding_id
                fund_id,
                asset_id,
                holding_date,
                random.choice(CURRENCIES),
                round(random.uniform(100, 10_000_000), 2),  # quantity
                round(random.uniform(1, 50_000), 4),         # market_price_usd
                round(random.uniform(1000, 100_000_000), 2), # market_value_usd
            ))
        return rows

    rdd = spark.sparkContext.parallelize(range(NUM_PARTS), NUM_PARTS).flatMap(gen)
    schema = StructType([
        StructField("holding_id",        LongType(),    False),
        StructField("fund_id",           IntegerType(), False),
        StructField("asset_id",          IntegerType(), False),
        StructField("holding_date",      DateType(),    False),
        StructField("currency",          StringType(),  False),
        StructField("quantity",          DoubleType(),  False),
        StructField("market_price_usd",  DoubleType(),  False),
        StructField("market_value_usd",  DoubleType(),  False),
    ])
    df = spark.createDataFrame(rdd, schema)

    # CSV with too many partitions → small-files problem
    df.repartition(2000).write.mode("overwrite") \
        .option("header", "true") \
        .csv("data/fund_holdings_csv")
    print("  ✓ Holdings as CSV (2000 small files)")

    # Same data as Parquet for the optimized pipeline
    df.repartition(50).write.mode("overwrite").parquet("data/fund_holdings_parquet")
    print("  ✓ Same data as Parquet (50 files)")


def gen_deals(spark):
    print(f"Generating {NUM_DEALS:,} deals...")
    NUM_PARTS = 50
    rows_per_part = NUM_DEALS // NUM_PARTS

    def gen(pid):
        random.seed(pid + 9999)
        start = datetime(2024, 1, 1)
        rows = []
        for i in range(rows_per_part):
            if random.random() < 0.85:
                fund_id = random.choice(HOT_FUNDS)
            else:
                fund_id = random.randint(5, NUM_FUNDS - 1)
            deal_ts = start + timedelta(
                days=random.randint(0, 700), seconds=random.randint(0, 86400))
            
            rows.append((
                pid * rows_per_part + i,
                fund_id,
                random.randint(0, NUM_ASSETS - 1),
                random.choice(["BUY", "SELL", "DISTRIBUTION", "DIVIDEND"]),
                random.choice(CURRENCIES),
                round(random.uniform(10_000, 100_000_000), 2),
                deal_ts,
            ))
        return rows

    rdd = spark.sparkContext.parallelize(range(NUM_PARTS), NUM_PARTS).flatMap(gen)
    schema = StructType([
        StructField("deal_id",      LongType(),      False),
        StructField("fund_id",      IntegerType(),   False),
        StructField("asset_id",     IntegerType(),   False),
        StructField("deal_type",    StringType(),    False),
        StructField("currency",     StringType(),    False),
        StructField("amount_usd",   DoubleType(),    False),
        StructField("deal_ts",      TimestampType(), False),
    ])
    df = spark.createDataFrame(rdd, schema)
    df.repartition(50).write.mode("overwrite").parquet("data/deals_parquet")
    print(f"  ✓ {NUM_DEALS:,} deals")


if __name__ == "__main__":
    spark = get_spark()
    if not os.path.exists("data/funds"):
        gen_funds(spark)
    if not os.path.exists("data/assets"):
        gen_assets(spark)
    if not os.path.exists("data/fund_managers"):
        gen_fund_managers(spark)
    if not os.path.exists("data/fx_rates"):
        gen_fx_rates(spark)
    if not os.path.exists("data/fund_holdings_csv"):
        gen_holdings(spark)
    if not os.path.exists("data/deals_parquet"):
        gen_deals(spark)
    print("\n✓ Data generation complete.")
    spark.stop()