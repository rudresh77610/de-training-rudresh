"""SILVER masters: exchange rates, countries, stores, products and customers.

Same cleaning as the orders: trim, cast, standardise, newest record wins,
corrupt rows and rows with no key -> silver_rejects, good rows saved with MERGE INTO.

Run it from the day04 folder (before silver_orders):
  python3 -m silver.silver_masters
"""
from pyspark.sql.functions import col, lit, lower, upper, split, to_date, current_timestamp

import config
from lake_utils import (trim_text_columns, fix_country_codes, split_good_and_bad,
                        build_rejects, save_with_merge)
from spark_session import get_spark

spark = get_spark("silver_masters")
SILVER_REJECTS = config.SILVER + "/silver_rejects"
AUDIT = ["ingest_ts", "source_file", "batch_id", "_corrupt_record"]
NO_RULES = lit(None).cast("string")      # masters have no extra rules, only corrupt + missing key


def read_bronze(name):
    return spark.read.format("delta").load(config.BRONZE + "/" + name)


def save(good, bad, name, key_columns, raw_columns):
    """Save the good rows and the rejected rows."""
    good = good.drop("_corrupt_record").withColumn("silver_ts", current_timestamp())
    result = save_with_merge(spark, good, config.SILVER + "/" + name, key_columns)
    rejects = build_rejects(bad, name, key_columns, raw_columns)
    save_with_merge(spark, rejects, SILVER_REJECTS, ["reject_key"], only_if_newer=False)
    print(f"OK    {name}: {good.count()} good rows ({result}), {rejects.count()} rejected")


# ---------------------------------------------------------------- exchange_rate
columns = ["rate_date", "currency_code", "usd_per_unit"]
rates = (read_bronze("india_exchange_rate").select(*columns, *AUDIT)
         .unionByName(read_bronze("gulf_exchange_rate").select(*columns, *AUDIT)))   
rates = trim_text_columns(rates, ["rate_date", "currency_code"])  
rates = rates.withColumn("currency_code", upper(col("currency_code")))
rates = rates.withColumn("rate_date", to_date(col("rate_date"), "yyyy-MM-dd"))
rates = rates.withColumn("usd_per_unit", col("usd_per_unit").cast("double"))
good, bad = split_good_and_bad(rates, ["rate_date", "currency_code"], NO_RULES)
save(good, bad, "exchange_rate", ["rate_date", "currency_code"], columns)

# ---------------------------------------------------------------- dim_country
# India's country details are inside the big India orders file, so we take one row from there.
gulf_country = read_bronze("gulf_country").select("country_code", "currency_code", "timezone", "aliases", *AUDIT)
india_country = (read_bronze("india_orders")
                 .select("country_code", "currency_code", "timezone",
                         split(col("aliases"), r"\|").alias("aliases"), *AUDIT)
                 .dropDuplicates(["country_code"]))
countries = india_country.unionByName(gulf_country)
countries = trim_text_columns(countries, ["country_code", "currency_code", "timezone"])
countries = fix_country_codes(countries, "country_code")
countries = countries.withColumn("currency_code", upper(col("currency_code")))
good, bad = split_good_and_bad(countries, ["country_code"], NO_RULES)
save(good, bad, "dim_country", ["country_code"], ["country_code", "currency_code", "timezone"])

# ---------------------------------------------------------------- dim_store
columns = ["store_id", "store_name", "country_code", "city_name", "manager", "region", "effective_from"]
stores = (read_bronze("india_store").select(*columns, *AUDIT)
          .unionByName(read_bronze("gulf_store").select(*columns, *AUDIT)))
stores = trim_text_columns(stores, columns)
stores = fix_country_codes(stores, "country_code")
stores = stores.withColumn("region", upper(col("region")))
stores = stores.withColumn("effective_from", to_date(col("effective_from"), "yyyy-MM-dd"))
good, bad = split_good_and_bad(stores, ["store_id"], NO_RULES)
save(good, bad, "dim_store", ["store_id"], columns)

# ---------------------------------------------------------------- dim_product
columns = ["item_id", "description", "item_type", "item_category", "list_price", "effective_from"]
products = (read_bronze("india_product").select(*columns, *AUDIT)
            .unionByName(read_bronze("gulf_product").select(*columns, *AUDIT)))
products = trim_text_columns(products, ["item_id", "description", "item_type", "item_category", "effective_from"])
products = products.withColumn("list_price", col("list_price").cast("double"))
products = products.withColumn("effective_from", to_date(col("effective_from"), "yyyy-MM-dd"))
good, bad = split_good_and_bad(products, ["item_id"], NO_RULES)
save(good, bad, "dim_product", ["item_id"], columns)

# ---------------------------------------------------------------- dim_customer
# India's customers are inside the big India orders file. Gulf customers have their own file.
india_customers = read_bronze("india_orders").select(
    "customer_id", "customer_name", "email", "phone",
    col("customer_country_code").alias("country_code"),
    col("customer_city").alias("city_name"),
    "signup_date", *AUDIT)
gulf_customers = read_bronze("gulf_customer").select(
    "customer_id", "customer_name", "email", "phone", "country_code", "city_name",
    "signup_date", *AUDIT)
customers = india_customers.unionByName(gulf_customers)
columns = ["customer_id", "customer_name", "email", "phone", "country_code", "city_name", "signup_date"]
customers = trim_text_columns(customers, columns)
customers = fix_country_codes(customers, "country_code")
customers = customers.withColumn("email", lower(col("email")))
customers = customers.withColumn("signup_date", to_date(col("signup_date"), "yyyy-MM-dd"))
good, bad = split_good_and_bad(customers, ["customer_id"], NO_RULES)
save(good, bad, "dim_customer", ["customer_id"], columns)

spark.stop()
