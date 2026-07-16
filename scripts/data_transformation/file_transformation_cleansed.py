import logging
from pyspark.sql import SparkSession

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)
spark = SparkSession.builder \
    .appName("DE") \
    .getOrCreate()
logger.info("Reading raw table...")
metadata_df = spark.read.parquet(
    "/Users/arun/Desktop/DE/metadata/configtables/meta_data_table"
)

metadata = metadata_df.collect()

dataframes = {}

for row in metadata:
    table_name = row["table_name"]
    path = row["target_path"]

    dataframes[table_name] = spark.read.parquet(path)


#Dummy transformation 1
constructors_df = dataframes["constructors"]
constructorResults_df = dataframes["constructorResults"]


#constructors and constructorResults
result_df = (
    constructors_df.alias("src")
    .join(
        constructorResults_df.alias("tgt"),
        (constructors_df["constructorId"] == constructorResults_df["constructorId"]),
        "left"
    )
)
constructordata_df=result_df.drop(constructorResults_df["constructorId"])

#Dummy transformation 2

laptiming_df = dataframes["lapTimes"]
pitstops_df = dataframes["pitStops"]

result_df = (
    pitstops_df.alias("src")
    .join(
        laptiming_df.alias("tgt"),
        (pitstops_df["raceId"] == laptiming_df["raceId"]) & (pitstops_df["driverId"] == laptiming_df["driverId"]),
        "left"
    )
)
lap_pit_data=result_df.drop(laptiming_df["raceId"], laptiming_df["driverId"])

#Dummy transformation 3

circuits_df = dataframes["circuits"]
races_df = dataframes["races"]

result_df = (
    circuits_df.alias("src")
    .join(
        races_df.alias("tgt"),
        circuits_df["circuitId"] == races_df["circuitId"],
        "left"
    )
)
circuits_races_data=result_df.drop(races_df["circuitId"]).show(1)

logger.info("Transformation completed...")