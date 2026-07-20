import logging
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("Data_ingestion").getOrCreate()

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger(__name__)

logger.info("Reading metadata table...")

import os

METADATA_PATH = os.environ.get(
    "METADATA_PATH",
    "metadata/configtables/meta_data_table"
)

logger.info(f"Reading metadata from: {METADATA_PATH}")

metadata_df = spark.read.parquet(METADATA_PATH)

# metadata_df = spark.read.parquet(
#     "/Users/arun/Desktop/DE/metadata/configtables/meta_data_table"
# )

logger.info(f"Metadata table loaded successfully. Total tables: {metadata_df.count()}")


def create_parquet(source_path, target_path, header, infer_schema):

    logger.info(f"Reading source file: {source_path}")

    df = (
        spark.read
        .option("header", header)
        .option("inferSchema", infer_schema)
        .csv(source_path)
    )

    logger.info(f"Rows read: {df.count()}")

    logger.info(f"Writing parquet to: {target_path}")

    (
        df.write
        .mode("overwrite")
        .parquet(target_path)
    )

    logger.info("Parquet write completed.")


logger.info("Starting ingestion process...")

for row in metadata_df.collect():

    logger.info(f"Processing table: {row.table_name}")

    create_parquet(
        source_path=row.source_path,
        target_path=row.target_path,
        header=row.header,
        infer_schema=row.infer_schema
    )

    logger.info(f"Finished processing table: {row.table_name}")

logger.info("All tables processed successfully.")