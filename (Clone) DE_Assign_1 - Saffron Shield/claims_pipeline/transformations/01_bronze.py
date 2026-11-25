import dlt
from pyspark.sql import DataFrame
from pyspark.sql.functions import *

# 1. Base path of all folders -> folder -> files landing zone & catalog variable
base_path = "/Volumes/claims/raw/landing"
CATALOG = spark.conf.get("catalog","claims")

# 2. Configuration dictionary for all csv files tables
tables_config_csv = [
    {"table_name": "hospital_network_history", "folder": "hospital_network_history"},
    {"table_name": "hospitals", "folder": "hospitals"},
    {"table_name": "members", "folder": "members"},
    {"table_name": "plans", "folder": "plans"}
    # {"table_name": "provider_directory", "folder": "provider_directory"},
]
tables_config_json = [
    {"table_name": "claims", "folder": "claims_raw"},
    {"table_name": "policy_change", "folder": "policy_change"}
]

# 3. Reusable helper function for standardized audit metadata
def add_bronze_metadata(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("_ingest_ts", current_timestamp())
          .withColumn("_source_file", col("_metadata.file_path"))
    )

# 4. Helper function to create DLT reader dynamically
def generate_bronze_table_csv(folder_name: str):
    def read_stream():
        df = (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("cloudFiles.inferColumnTypes", "true")
            .option("cloudFiles.schemaLocation", f"{base_path}/_schemas/{folder_name}")
            .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
            .option("header", "true")
            .load(f"{base_path}/{folder_name}")
        )
        return add_bronze_metadata(df)
    return read_stream

def generate_bronze_table_json(folder_name: str):
    def read_stream():
        df = (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("cloudFiles.inferColumnTypes", "true")
            .option("cloudFiles.schemaLocation", f"{base_path}/_schemas/{folder_name}")
            # .option("multiline", "true")
            .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
            .load(f"{base_path}/{folder_name}")
        )
        return add_bronze_metadata(df)
    return read_stream

# 5. Dynamic loop to register all 6+ DLT tables automatically
for cfg in tables_config_csv:
    t_name = cfg["table_name"]
    f_name = cfg["folder"]
    
    # Decorate and register each table programmatically
    dlt.table(
        name=f"{CATALOG}.bronze.{t_name}",
        comment=f"Raw Auto Loader streaming bronze table for {f_name}"
    )(generate_bronze_table_csv(f_name))

for cfg in tables_config_json:
    t_name = cfg["table_name"]
    f_name = cfg["folder"]
    
    # Decorate and register each table programmatically
    dlt.table(
        name=f"{CATALOG}.bronze.{t_name}",
        comment=f"Raw Auto Loader streaming bronze table for {f_name}"
    )(generate_bronze_table_json(f_name))


