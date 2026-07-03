from pyspark import pipelines as dp
from pyspark.sql import functions as F

LANDING_ROOT = "/Volumes/ecommerce/default"

def create_bronze_table(table_name:str,source_path:str,source_format:str,reader_options:dict|None=None,comment:str="",additional_table_properties:dict|None=None):
    reader_options = reader_options or {}
    additional_table_properties = additional_table_properties or {}
    
    # Base table properties for bronze layer
    table_props = {"quality": "bronze"}
    table_props.update(additional_table_properties)
    
    @dp.table(
        name=table_name,
        comment=comment or f"Bronze ingestion of {source_format} files from {source_path}",
        table_properties=table_props,
    )
    def bronze_table():
        reader = (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", source_format)
            .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        )
        for key, value in reader_options.items():
            reader = reader.option(key, value)

        df = reader.load(source_path)

        # Standard bronze metadata columns -- same for every source,
        # regardless of format, which is what makes this auditable.
        return df.withColumns({
            "_source_file": F.col("_metadata.file_path"),
            "_ingested_at": F.current_timestamp(),
            "_source_format": F.lit(source_format)
        })

    return bronze_table

create_bronze_table(
    table_name="bronze_order",
    source_path=f"{LANDING_ROOT}/orders",
    source_format="json",
    reader_options={"multiLine": "true"},
    comment="Raw order events, ingested as-is from json.",
    additional_table_properties={"delta.columnMapping.mode": "name"},
)

create_bronze_table(
    table_name="bronze_customer",
    source_path=f"{LANDING_ROOT}/customers/csv_raw",
    source_format="csv",
    reader_options={
        "header": "true",
        "inferSchema": "false",
        "multiLine": "true",
        "quote": '"',
        "escape": '"',
    },
    comment="Raw customer dimension, ingested from converted CSV files.",
    additional_table_properties={"delta.columnMapping.mode": "name"},
)

create_bronze_table(
    table_name="bronze_product",
    source_path=f"{LANDING_ROOT}/products",
    source_format="csv",
    reader_options={"header": "true", "inferSchema": "false"},
    comment="Raw product dimension, ingested as-is from csv.",
    additional_table_properties={"delta.columnMapping.mode": "name"},
)
