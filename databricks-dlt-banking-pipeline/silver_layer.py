import dlt
from pyspark.sql import functions as F

# ---------------------------------------------------------------------------
# SILVER LAYER: Enrichment & CDC (SCD Type 1 & SCD Type 2)
# ---------------------------------------------------------------------------


# 1. CUSTOMERS: Enrich + SCD Type 1
@dlt.table(name="silver_customers_transformed", comment="Transformed data")
def silver_customers_transformed():
  """Enriches cleaned customer data with age, tenure in days, and DOB flags."""
  df = dlt.read_stream("bronze_customers_ingection_cleaned")

  return (
      df.withColumn(
          "current_age",
          F.floor(F.months_between(F.current_date(), F.col("dob")) / 12),
      )
      .withColumn("tenure_date", F.datediff(F.current_date(), F.col("join_date")))
      .withColumn(
          "dob_out_of_range_flag",
          (F.col("dob") < F.lit("1900-01-01"))
          | (F.col("dob") > F.current_date()),
      )
      .withColumn("transformation_date", F.current_timestamp())
  )


# Create target streaming table for Customers SCD Type 1
dlt.create_streaming_table(
    name="silver_customers_transformed_scd1",
    comment="Latest state of customer records (SCD Type 1)",
)

# Apply CDC updates (overwrites existing customer records on match)
dlt.apply_changes(
    target="silver_customers_transformed_scd1",
    source="silver_customers_transformed",
    keys=["customer_id"],
    sequence_by=F.col("transformation_date"),
    except_column_list=["transformation_date"],
    stored_as_scd_type=1,
)


# 2. ACCOUNTS & TRANSACTIONS: Enrich + SCD Type 2
@dlt.table(name="silver_accounts_transformed", comment="Transformed data")
def silver_accounts_transformed():
  """Classifies transaction channels/directions and extracts calendar parts."""
  df = dlt.read_stream("bronze_accounts_injection_cleaned")

  return (
      df.withColumn(
          "txn_channel_type",
          F.when(
              F.upper(F.col("txn_channel")).isin("ATM", "BRANCH"), "PHYSICAL"
          ).otherwise("DIGITAL"),
      )
      .withColumn(
          "txn_direction",
          F.when(F.upper(F.col("txn_type")) == "CREDIT", "IN").otherwise("OUT"),
      )
      .withColumn("txn_year", F.year(F.col("txn_date")))
      .withColumn("txn_month", F.month(F.col("txn_date")))
      .withColumn("txn_dayofweek", F.dayofweek(F.col("txn_date")))
      .withColumn("acc_transformation_date", F.current_timestamp())
  )


# Create target streaming table for Accounts SCD Type 2
dlt.create_streaming_table(
    name="silver_accounts_transformed_scd2",
    comment="Historical record of account transactions (SCD Type 2)",
)

# Apply Auto CDC flow (tracks historical versions with __START_AT / __END_AT)
dlt.apply_changes(
    target="silver_accounts_transformed_scd2",
    source="silver_accounts_transformed",
    keys=["txn_id"],
    sequence_by=F.col("acc_transformation_date"),
    except_column_list=["acc_transformation_date"],
    stored_as_scd_type=2,
)