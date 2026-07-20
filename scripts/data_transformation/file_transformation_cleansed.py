import logging
from pyspark.sql import SparkSession

#from scripts.data_ingestion.fileingestion_raw import METADATA_PATH
spark = SparkSession.builder.appName("Data_ingestion").getOrCreate()


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

spark = SparkSession.builder.appName("Data_Transformation").getOrCreate()


def get_transformed_dataframes():
    logger.info("Reading raw tables...")
    import os

    METADATA_PATH = os.environ.get(
    "METADATA_PATH",
    "metadata/configtables/meta_data_table"
)

    logger.info(f"Reading metadata from: {METADATA_PATH}")

    metadata_df = spark.read.parquet(METADATA_PATH)

    metadata = metadata_df.collect()

    dataframes = {}

    for row in metadata:
        table_name = row["table_name"]
        path = row["target_path"]
        dataframes[table_name] = spark.read.parquet(path)

#dummy transformation 1
    constructors_df = dataframes["constructors"]
    constructorResults_df = dataframes["constructorResults"]

    constructordata_df = (
        constructors_df.alias("src")
        .join(
            constructorResults_df.alias("tgt"),
            constructors_df["constructorId"] == constructorResults_df["constructorId"],
            "left",
        )
        .drop(constructorResults_df["constructorId"])
    )

#dummy transformation 2
    laptiming_df = dataframes["lapTimes"]
    pitstops_df = dataframes["pitStops"]

    lap_pit_data = (
        pitstops_df.alias("src")
        .join(
            laptiming_df.alias("tgt"),
            (pitstops_df["raceId"] == laptiming_df["raceId"]) &
            (pitstops_df["driverId"] == laptiming_df["driverId"]),
            "left",
        )
        .drop(laptiming_df["raceId"], laptiming_df["driverId"],laptiming_df["lap"],laptiming_df["milliseconds"],laptiming_df["time"])
    )

#dummy transformation 3
    circuits_df = dataframes["circuits"]
    races_df = dataframes["races"]

    circuits_races_data = (
        circuits_df.alias("src")
        .join(
            races_df.alias("tgt"),
            circuits_df["circuitId"] == races_df["circuitId"],
            "left",
        )
        .drop(races_df["circuitId"],races_df["name"],races_df["url"])
    )

    logger.info("Transformation completed...")

    return {
        "constructordata": constructordata_df,
        "lap_pit_data": lap_pit_data,
        "circuits_races_data": circuits_races_data,
    }