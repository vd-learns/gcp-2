# PySpark Practice: 20 Data Engineering Scenarios with Solutions

A practical learning guide for developing PySpark skills. The scenarios
cover file ingestion, data quality, transformations, joins, incremental
processing, and performance.

The examples use PySpark DataFrames. Try each scenario before reading
its solution.

## Common setup

``` python
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    DoubleType, TimestampType, DateType
)

spark = SparkSession.builder.appName("PySparkPractice").getOrCreate()
```

------------------------------------------------------------------------

## 1. Read a CSV file with a defined schema

**Scenario:** Read a customer CSV file with a header and apply an
explicit schema.

``` python
schema = StructType([
    StructField("CustomerID", StringType(), True),
    StructField("CustomerName", StringType(), True),
    StructField("Age", IntegerType(), True),
    StructField("City", StringType(), True)
])

df = (
    spark.read
    .option("header", True)
    .option("mode", "PERMISSIVE")
    .schema(schema)
    .csv("/data/customers.csv")
)

df.printSchema()
df.show()
print("Rows:", df.count())
```

**Key learning:** Explicit schemas make input expectations clear and
avoid relying on schema inference.

------------------------------------------------------------------------

## 2. Read all CSV files from a folder

**Scenario:** Load all CSV files from a directory into one DataFrame.

``` python
df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("/data/customer_files/*.csv")
)

df.show()
```

**Key learning:** Spark can read multiple matching files as one logical
DataFrame. For production pipelines, prefer an explicit schema over
inference.

------------------------------------------------------------------------

## 3. Handle null and blank values

**Scenario:** Replace missing city values with `UNKNOWN`, and remove
rows without a customer identifier.

``` python
cleaned_df = (
    df.withColumn(
        "City",
        F.when(
            F.col("City").isNull() | (F.trim(F.col("City")) == ""),
            F.lit("UNKNOWN")
        ).otherwise(F.col("City"))
    )
    .filter(
        F.col("CustomerID").isNotNull()
        & (F.trim(F.col("CustomerID")) != "")
    )
)

cleaned_df.show()
```

**Key learning:** Null and blank strings are different conditions.
Handle both when validating text fields.

------------------------------------------------------------------------

## 4. Find duplicate records

**Scenario:** Identify customer IDs that occur more than once.

``` python
duplicates_df = (
    df.groupBy("CustomerID")
      .count()
      .filter(F.col("count") > 1)
)

duplicates_df.show()
```

**Key learning:** Grouping and counting identifies duplicate keys.
Decide whether the business definition of a duplicate is based on one
key or a combination of columns.

------------------------------------------------------------------------

## 5. Remove exact duplicate rows

**Scenario:** Remove rows where every column has the same value.

``` python
deduplicated_df = df.dropDuplicates()
```

To deduplicate by a business key:

``` python
deduplicated_by_key_df = df.dropDuplicates(["CustomerID"])
```

**Key learning:** `dropDuplicates(["CustomerID"])` does not guarantee
which version is retained. Use a window when a rule such as "keep the
latest" is required.

------------------------------------------------------------------------

## 6. Keep the latest record for each customer

**Scenario:** A customer can have multiple updates. Retain the record
with the latest update timestamp.

``` python
window_spec = (
    Window.partitionBy("CustomerID")
          .orderBy(
              F.col("UpdatedAt").desc_nulls_last(),
              F.col("IngestionTime").desc_nulls_last()
          )
)

latest_df = (
    df.withColumn("row_num", F.row_number().over(window_spec))
      .filter(F.col("row_num") == 1)
      .drop("row_num")
)
```

**Key learning:** Use `row_number()` with a deterministic ordering and
tie-breaker columns.

------------------------------------------------------------------------

## 7. Validate email addresses and separate invalid rows

**Scenario:** Separate records with a basic email-format failure from
records that pass the check.

``` python
email_pattern = r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$"

valid_df = df.filter(
    F.col("Email").isNotNull()
    & F.col("Email").rlike(email_pattern)
)

invalid_df = df.filter(
    F.col("Email").isNull()
    | ~F.col("Email").rlike(email_pattern)
)

print("Valid:", valid_df.count())
print("Invalid:", invalid_df.count())
```

**Key learning:** A regular expression checks format, not whether an
email address exists.

------------------------------------------------------------------------

## 8. Add validation reasons to rejected records

**Scenario:** Reject rows with a missing customer ID, negative amount,
or missing transaction date. Record all applicable reasons.

``` python
checked_df = df.withColumn(
    "validation_reason",
    F.concat_ws(
        "; ",
        F.when(
            F.col("CustomerID").isNull()
            | (F.trim(F.col("CustomerID")) == ""),
            F.lit("Missing CustomerID")
        ),
        F.when(
            F.col("Amount").isNull() | (F.col("Amount") < 0),
            F.lit("Invalid Amount")
        ),
        F.when(
            F.col("TransactionDate").isNull(),
            F.lit("Missing TransactionDate")
        )
    )
)

valid_df = checked_df.filter(F.col("validation_reason") == "")
quarantine_df = checked_df.filter(F.col("validation_reason") != "")
```

**Key learning:** Keep rejected records and their reasons so issues can
be investigated and measured.

------------------------------------------------------------------------

## 9. Calculate totals by customer

**Scenario:** Calculate total amount, number of transactions, and
average transaction amount for each customer.

``` python
customer_summary = (
    df.groupBy("CustomerID")
      .agg(
          F.sum("Amount").alias("total_amount"),
          F.count("*").alias("transaction_count"),
          F.avg("Amount").alias("average_amount")
      )
)

customer_summary.show()
```

**Key learning:** Use `groupBy()` with `agg()` for multiple aggregations
in one grouped operation.

------------------------------------------------------------------------

## 10. Calculate monthly transaction totals

**Scenario:** Summarize transaction amounts by month.

``` python
monthly_summary = (
    df.withColumn(
        "transaction_month",
        F.date_format(F.to_date("TransactionDate"), "yyyy-MM")
    )
    .groupBy("transaction_month")
    .agg(
        F.sum("Amount").alias("monthly_total"),
        F.count("*").alias("transaction_count")
    )
    .orderBy("transaction_month")
)

monthly_summary.show()
```

**Key learning:** Convert date strings to date values before applying
date functions. For reporting, a month-start date can be useful as well.

------------------------------------------------------------------------

## 11. Find the top three transactions per customer

**Scenario:** Return each customer's three highest-value transactions.

``` python
window_spec = (
    Window.partitionBy("CustomerID")
          .orderBy(
              F.col("Amount").desc(),
              F.col("TransactionID").asc()
          )
)

top_three_df = (
    df.withColumn("row_num", F.row_number().over(window_spec))
      .filter(F.col("row_num") <= 3)
      .drop("row_num")
)

top_three_df.show()
```

**Key learning:** `row_number()` returns a fixed number of rows per
group. Use `rank()` or `dense_rank()` if ties should share a rank.

------------------------------------------------------------------------

## 12. Calculate a running total

**Scenario:** Calculate a running transaction amount for each customer
in transaction-date order.

``` python
window_spec = (
    Window.partitionBy("CustomerID")
          .orderBy("TransactionDate", "TransactionID")
          .rowsBetween(Window.unboundedPreceding, Window.currentRow)
)

running_total_df = df.withColumn(
    "running_total",
    F.sum("Amount").over(window_spec)
)

running_total_df.show()
```

**Key learning:** Window frames define which rows contribute to each
running calculation. Include tie-breakers in the ordering.

------------------------------------------------------------------------

## 13. Join customer and transaction data

**Scenario:** Add customer names to transaction records.

``` python
enriched_df = transactions_df.join(
    customers_df,
    on="CustomerID",
    how="inner"
)

enriched_df.show()
```

**Key learning:** Choose join type based on the required output. An
inner join removes unmatched rows; a left join preserves all rows from
the left DataFrame.

------------------------------------------------------------------------

## 14. Find transactions with no matching customer

**Scenario:** Identify transactions whose customer ID is not present in
the customer DataFrame.

``` python
orphan_transactions_df = transactions_df.join(
    customers_df.select("CustomerID").distinct(),
    on="CustomerID",
    how="left_anti"
)

orphan_transactions_df.show()
```

**Key learning:** A left-anti join returns rows from the left side with
no matching key on the right.

------------------------------------------------------------------------

## 15. Find customers who have never made a transaction

**Scenario:** Identify customers without any transaction record.

``` python
inactive_customers_df = customers_df.join(
    transactions_df.select("CustomerID").distinct(),
    on="CustomerID",
    how="left_anti"
)

inactive_customers_df.show()
```

**Key learning:** A left-anti join is useful for missing relationship
checks and identifying records absent from another dataset.

------------------------------------------------------------------------

## 16. Identify new records for an incremental load

**Scenario:** Compare incoming source records with an existing target
using `TransactionID`. Return only keys that are not already in the
target.

``` python
new_records_df = source_df.join(
    target_df.select("TransactionID").distinct(),
    on="TransactionID",
    how="left_anti"
)

new_records_df.show()
```

**Key learning:** This identifies inserts. It does not detect changes to
existing records.

------------------------------------------------------------------------

## 17. Identify changed records

**Scenario:** Find source records whose business attributes differ from
the target version.

``` python
source = source_df.alias("s")
target = target_df.alias("t")

changed_records_df = (
    source.join(target, on="TransactionID", how="inner")
    .filter(
        ~F.col("s.CustomerID").eqNullSafe(F.col("t.CustomerID"))
        | ~F.col("s.Amount").eqNullSafe(F.col("t.Amount"))
        | ~F.col("s.Status").eqNullSafe(F.col("t.Status"))
    )
    .select("s.*")
)

changed_records_df.show()
```

**Key learning:** Null-safe equality helps compare nullable fields.
Compare the business columns that define a change, not just a timestamp.

------------------------------------------------------------------------

## 18. Filter records using a watermark

**Scenario:** Process only records updated after the last successful
processing timestamp.

``` python
last_watermark = "2026-01-01 00:00:00"

incremental_df = df.filter(
    F.col("UpdatedAt") > F.to_timestamp(F.lit(last_watermark))
)

incremental_df.show()
```

**Key learning:** A production pipeline must persist its watermark and
define how it handles late-arriving records, retries, timezone
differences and timestamp precision.

------------------------------------------------------------------------

## 19. Use a broadcast join for a small lookup DataFrame

**Scenario:** Join a large transaction DataFrame to a small country-code
lookup DataFrame.

``` python
result_df = transactions_df.join(
    F.broadcast(country_lookup_df),
    on="CountryCode",
    how="left"
)

result_df.explain("formatted")
```

**Key learning:** Broadcast only when the lookup is small enough to fit
safely in executor memory. Inspect the physical plan to verify the join
strategy.

------------------------------------------------------------------------

## 20. Optimize partitioning and reuse an expensive DataFrame

**Scenario:** Reduce output partitions before writing and cache a
filtered DataFrame that is used multiple times.

``` python
filtered_df = transactions_df.filter(F.col("Amount") > 0).cache()

# An action materializes the cached DataFrame.
filtered_df.count()

# Reuse it for separate outputs.
customer_totals = filtered_df.groupBy("CustomerID").agg(
    F.sum("Amount").alias("total_amount")
)

status_totals = filtered_df.groupBy("Status").count()

customer_totals.show()
status_totals.show()

# Reduce partitions when appropriate before writing.
output_df = filtered_df.coalesce(4)

output_df.write.mode("overwrite").parquet("/data/output/transactions")

filtered_df.unpersist()
```

**Key learning:** - `repartition(n)` redistributes data and generally
causes a shuffle. - `coalesce(n)` reduces partitions and generally
avoids a full shuffle. - `cache()` is useful when an expensive DataFrame
is reused. - Always unpersist cached data when it is no longer needed. -
Avoid caching every intermediate DataFrame.

------------------------------------------------------------------------

# Additional concepts to revise

## Common DataFrame operations

  Requirement              PySpark operation
  ------------------------ ------------------------
  Select columns           `select()`
  Filter rows              `filter()` / `where()`
  Add or update a column   `withColumn()`
  Rename a column          `withColumnRenamed()`
  Remove columns           `drop()`
  Remove duplicates        `dropDuplicates()`
  Group and aggregate      `groupBy()` / `agg()`
  Join DataFrames          `join()`
  Sort records             `orderBy()`
  Union DataFrames         `unionByName()`
  Replace nulls            `fillna()`
  Inspect schema           `printSchema()`
  Inspect execution plan   `explain()`

## Common senior-level discussion topics

### SCD Type 1

Overwrite the existing dimension record with the latest values.
Historical values are not retained.

### SCD Type 2

Retain history by expiring the previous version and inserting a new
version. Typical columns include `effective_from`, `effective_to`, and
`is_current`.

### Idempotency

Rerunning a batch should not create duplicate results or corrupt the
target. Use stable business keys, batch tracking, deterministic
transformations and an appropriate transactional write strategy.

### Data skew

Some keys may contain far more records than others, causing uneven
partition workloads. Diagnose skew before considering salting or other
mitigation.

### Shuffle

A shuffle redistributes data across partitions, commonly during joins,
aggregations and repartitioning. Large shuffles can increase network,
disk and execution costs.

### Avoid collecting large datasets

`collect()` transfers all rows to the driver. Use distributed DataFrame
operations for large data and reserve `show()` or bounded samples for
inspection.

### Test edge cases

For every coding scenario, consider: - Empty input. - Null and blank
values. - Duplicate keys. - Tied timestamps. - Invalid dates and numeric
values. - Unmatched join keys. - Late-arriving records. - Unexpected or
missing columns.

------------------------------------------------------------------------

# Suggested practice method

1.  Attempt each scenario without looking at the solution.
2.  Run it with a small sample DataFrame.
3.  Add at least two edge cases.
4.  Check the output schema as well as the values.
5.  Explain the approach and its performance implications aloud.

The goal is to become comfortable translating a data requirement into
correct, readable and scalable PySpark code.
