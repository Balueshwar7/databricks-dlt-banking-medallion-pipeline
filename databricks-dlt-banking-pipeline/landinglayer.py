import dlt

# ---------------------------------------------------------------------------
# LANDING LAYER: Incremental Raw Data Ingestion using Auto Loader
# ---------------------------------------------------------------------------


@dlt.table(
    name="landing_customers_incrmental",
    comment="Incremental ingestion from volume-customers",
)
def landing_customers_incrmental():
  """Incrementally reads raw customer CSV files from the Unity Catalog volume."""
  return (
      spark.readStream.format("cloudFiles")
      .option("cloudFiles.format", "csv")
      .option("header", "true")
      .option("cloudFiles.inferColumnTypes", "true")
      .load(
          "/Volumes/dlt_bank_project_catalog/dlt_bank_project_schema/dlt_bank_project_volume/customers/"
      )
  )


@dlt.table(
    name="landing_accounts_transactions_incremental",
    comment="Incremental ingestion from volume-accounts",
)
def landing_accounts_transactions_incremental():
  """Incrementally reads raw account and transaction CSV files from the Unity Catalog volume."""
  return (
      spark.readStream.format("cloudFiles")
      .option("cloudFiles.format", "csv")
      .option("header", "true")
      .option("cloudFiles.inferColumnTypes", "true")
      .load(
          "/Volumes/dlt_bank_project_catalog/dlt_bank_project_schema/dlt_bank_project_volume/accounts/"
      )
  )