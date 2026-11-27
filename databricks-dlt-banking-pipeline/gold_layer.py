import dlt
from pyspark.sql import functions as F

# ---------------------------------------------------------------------------
# GOLD LAYER: Business-Level Customer & Account Summary (Materialized View)
# ---------------------------------------------------------------------------


@dlt.table(
    name="gold_customer_account_summary",
    comment=(
        "Gold layer summary combining customer demographics with current"
        " account balances and transaction metrics"
    ),
)
def gold_customer_account_summary():
  """Aggregates active SCD2 account transactions and joins them with SCD1 customer profiles."""
  # Batch read from Silver tables (equivalent to CREATE LIVE TABLE / Materialized View)
  customers_df = dlt.read("silver_customers_transformed_scd1")
  accounts_df = dlt.read("silver_accounts_transformed_scd2")

  # Step 1: Filter active SCD Type 2 rows (__END_AT IS NULL) and aggregate at the account level
  current_accounts = (
      accounts_df.filter(F.col("__END_AT").isNull())
      .groupBy("account_id", "customer_id", "account_type")
      .agg(
          F.max("balance").alias("current_balance"),
          F.countDistinct("txn_id").alias("total_txns"),
          F.sum(
              F.when(F.col("txn_direction") == "IN", F.col("txn_amount")).otherwise(0)
          ).alias("total_inflow"),
          F.sum(
              F.when(
                  F.col("txn_direction") == "OUT", F.abs(F.col("txn_amount"))
              ).otherwise(0)
          ).alias("total_outflow"),
          F.sum(
              F.when(F.col("txn_channel_type") == "DIGITAL", 1).otherwise(0)
          ).alias("digital_txn_count"),
          F.sum(
              F.when(F.col("txn_channel_type") == "PHYSICAL", 1).otherwise(0)
          ).alias("physical_txn_count"),
      )
  )

  # Step 2: Roll up account-level metrics to the customer level
  customer_account_agg = current_accounts.groupBy("customer_id").agg(
      F.countDistinct("account_id").alias("total_accounts"),
      F.sum("current_balance").alias("net_balance"),
      F.sum(
          F.when(
              F.col("account_type") == "SAVINGS", F.col("current_balance")
          ).otherwise(0)
      ).alias("savings_balance"),
      F.sum(
          F.when(
              F.col("account_type") == "CURRENT", F.col("current_balance")
          ).otherwise(0)
      ).alias("current_account_balance"),
      F.sum(
          F.when(
              F.col("account_type") == "LOAN", F.col("current_balance")
          ).otherwise(0)
      ).alias("loan_balance"),
      F.sum("total_txns").alias("total_transactions"),
      F.round(F.sum("total_inflow"), 2).alias("total_inflow_amount"),
      F.round(F.sum("total_outflow"), 2).alias("total_outflow_amount"),
      F.sum("digital_txn_count").alias("digital_txns"),
      F.sum("physical_txn_count").alias("physical_txns"),
  )

  # Step 3: Left join customer demographics with aggregated account metrics
  return (
      customers_df.alias("c")
      .join(customer_account_agg.alias("a"), on="customer_id", how="left")
      .select(
          F.col("c.customer_id"),
          F.col("c.name"),
          F.col("c.city"),
          F.col("c.gender"),
          F.col("c.occupation"),
          F.col("c.income_range"),
          F.col("c.risk_segment"),
          F.col("c.status").alias("customer_status"),
          F.col("c.preferred_channel"),
          F.when(F.col("c.dob_out_of_range_flag") == True, F.lit(None))
          .otherwise(F.col("c.current_age"))
          .alias("valid_age"),
          F.col("c.tenure_date").alias("tenure_days"),
          F.coalesce(F.col("a.total_accounts"), F.lit(0)).alias(
              "total_accounts"
          ),
          F.coalesce(F.col("a.net_balance"), F.lit(0.0)).alias("net_balance"),
          F.coalesce(F.col("a.savings_balance"), F.lit(0.0)).alias(
              "savings_balance"
          ),
          F.coalesce(F.col("a.current_account_balance"), F.lit(0.0)).alias(
              "current_account_balance"
          ),
          F.coalesce(F.col("a.loan_balance"), F.lit(0.0)).alias("loan_balance"),
          F.coalesce(F.col("a.total_transactions"), F.lit(0)).alias(
              "total_transactions"
          ),
          F.coalesce(F.col("a.total_inflow_amount"), F.lit(0.0)).alias(
              "total_inflow_amount"
          ),
          F.coalesce(F.col("a.total_outflow_amount"), F.lit(0.0)).alias(
              "total_outflow_amount"
          ),
          F.coalesce(F.col("a.digital_txns"), F.lit(0)).alias("digital_txns"),
          F.coalesce(F.col("a.physical_txns"), F.lit(0)).alias("physical_txns"),
      )
  )