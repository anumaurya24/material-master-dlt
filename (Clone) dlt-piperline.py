# Databricks notebook source
import dlt
from pyspark.sql.functions import (
    current_timestamp, trim, col, when, to_timestamp, lit
)
from pyspark.sql.types import DoubleType

RAW_PATH = "/Volumes/workspace/damg7370/datastore/"
TARGET_DB = "workspace.damg7370"

@dlt.table(
    name="mm_bronze",
    comment="Raw ingestion of pipe-delimited material master files from UC Volume"
)
def mm_bronze():
    return (
        spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("cloudFiles.inferColumnTypes", "true")
            .option("header", "true")
            .option("delimiter", "|")
            .load(RAW_PATH)
            .withColumn("ingest_ts", current_timestamp())
            .withColumn("source_file", col("_metadata.file_path"))
    )

@dlt.table(
    name="mm_silver",
    comment="Cleaned & standardized material master"
)
@dlt.expect("valid_material_id", "material_id IS NOT NULL")
def mm_silver():
    df = (
        dlt.read_stream("mm_bronze")
          .select(
              trim(col("material_id")).alias("material_id"),
              trim(col("plant")).alias("plant_code"),
              trim(col("material_name")).alias("material_desc"),
              trim(col("uom")).alias("base_uom"),
              trim(col("category")).alias("material_type"),
              trim(col("sub_category")).alias("division"),
              trim(col("last_updated")).alias("created_on"),
              trim(col("unit_cost")).alias("gross_weight"),
              trim(col("uom")).alias("weight_uom"),
              trim(col("status")).alias("is_active"),
              "ingest_ts", "source_file"
          )
          .select([
              when((col(c) == "") | col(c).isNull(), None).otherwise(col(c)).alias(c)
              for c in [
                  "material_id","plant_code","material_desc","base_uom","material_type",
                  "division","created_on","gross_weight","weight_uom","is_active","ingest_ts","source_file"
              ]
          ])
          .withColumn("gross_weight", col("gross_weight").cast(DoubleType()))
          .withColumn("created_on", to_timestamp("created_on"))
          .withColumn(
              "is_active",
              when(col("is_active").isin("1","Y","true","TRUE"), lit(True))
              .when(col("is_active").isin("0","N","false","FALSE"), lit(False))
              .otherwise(None)
          )
    )
    return df
