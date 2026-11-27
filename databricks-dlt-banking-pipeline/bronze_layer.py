import dlt
from pyspark.sql import functions as F

# ---------------------------------------------------------------------------
# BRONZE LAYER: Data Quality Constraints & Standardization
# ---------------------------------------------------------------------------

# Customer quality expectation rules
customer_fail_rules = {"valid_customer_id": "customer_id IS NOT NULL"}

customer_drop_rules = {
    "valid_name": "name IS NOT NULL",
    "valid_dob": "dob IS NOT NULL",
    "valid_city": "city IS NOT NULL",
    "valid_join_date": "join_date IS NOT NULL",
    "valid_email": (
        "email IS NOT NULL AND email RLIKE"
        " '^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\\\\.[A-Za-z]{2,}$'"
    ),
    "valid_phone": "phone_number IS NOT NULL",
    "valid_channel": "preferred_channel IS NOT NULL",
    "valid_occupation": "occupation IS NOT NULL",
    "valid_income": "income_range IS NOT NULL",
    "valid_risk_segment": "risk_segment IS NOT NULL",
}

customer_warn_rules = {
    "valid_gender": "gender IS NOT NULL",
    "valid_status": "status IS NOT NULL",
}


@dlt.table(
    name="bronze_customers_ingection_cleaned",
    comment="cleaned customer data",
    table_properties={"quality": "bronze"},
)
@dlt.expect_all_or_fail(customer_fail_rules)
@dlt.expect_all_or_drop(customer_drop_rules)
@dlt.expect_all(customer_warn_rules)
def bronze_customers_ingection_cleaned():
  """Cleans customer records, validates UK phone numbers, and enforces quality rules."""
  df = dlt.read_stream("landing_customers_incrmental")

  # Keep only valid UK phone numbers (+44 followed by 10 digits)
  df_filtered = df.filter(
      F.regexp_replace(F.trim(F.col("phone_number")), r"[^0-9\+]", "").rlike(
          r"^\+44\d{10}$"
      )
  )

  return df_filtered.select(
      F.col("customer_id").cast("bigint").alias("customer_id"),
      F.upper(F.col("name")).alias("name"),
      F.col("dob").cast("date").alias("dob"),
      F.when(F.col("gender") == "M", "Male")
      .when(F.col("gender") == "F", "Female")
      .otherwise("Other")
      .alias("gender"),
      F.upper(F.col("city")).alias("city"),
      F.col("join_date").cast("date").alias("join_date"),
      F.when(
          F.col("status").isNull() | (F.trim(F.col("status")) == ""), "UNKNOWN"
      )
      .otherwise(F.upper(F.col("status")))
      .alias("status"),
      F.lower(F.col("email")).alias("email"),
      F.col("phone_number").cast("string").alias("phone_number"),
      F.upper(F.col("preferred_channel")).alias("preferred_channel"),
      F.upper(F.col("occupation")).alias("occupation"),
      F.upper(F.col("income_range")).alias("income_range"),
      F.upper(F.col("risk_segment")).alias("risk_segment"),
  )


# Account & transaction quality expectation rules
account_fail_rules = {"valid_account_id": "account_id IS NOT NULL"}

account_drop_rules = {
    "valid_customer_id": "customer_id IS NOT NULL",
    "valid_account_type": "upper(account_type) IN ('CURRENT', 'SAVINGS', 'LOAN')",
    "valid_balance": "balance IS NOT NULL",
    "valid_txn_id": "txn_id IS NOT NULL",
    "valid_txn_date": "txn_date IS NOT NULL",
    "valid_txn_amount": "txn_amount IS NOT NULL",
    "valid_txn_type": "txn_type IS NOT NULL",
    "valid_txn_channel": "txn_channel IS NOT NULL",
}


@dlt.table(
    name="bronze_accounts_injection_cleaned",
    comment="cleaned account_transaction data",
    table_properties={"quality": "bronze"},
)
@dlt.expect_all_or_fail(account_fail_rules)
@dlt.expect_all_or_drop(account_drop_rules)
def bronze_accounts_injection_cleaned():
  """Standardizes transaction types, casts data types, and drops invalid records."""
  df = dlt.read_stream("landing_accounts_transactions_incremental")

  return df.select(
      F.col("account_id").cast("bigint").alias("account_id"),
      F.col("customer_id").cast("bigint").alias("customer_id"),
      F.upper(F.col("account_type")).alias("account_type"),
      F.col("balance").cast("double").alias("balance"),
      F.col("txn_id").cast("bigint").alias("txn_id"),
      F.col("txn_date").cast("date").alias("txn_date"),
      F.when(F.upper(F.col("txn_type")).isin("DEBITT", "DEBIT"), "DEBIT")
      .when(F.upper(F.col("txn_type")).isin("CREDIT", "CREDITT"), "CREDIT")
      .otherwise("UNKNOWN")
      .alias("txn_type"),
      F.col("txn_amount").cast("double").alias("txn_amount"),
      F.upper(F.col("txn_channel")).alias("txn_channel"),
  )