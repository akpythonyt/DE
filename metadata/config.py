from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, BooleanType
import logging
# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger(__name__)

spark = (
    SparkSession.builder
    .appName("DE")
    .master("local[*]")
    .getOrCreate()
)
logger.info("Schema and metadata table creation started...")
metadata_schema = StructType([
    StructField("table_name", StringType(), False),
    StructField("source_path", StringType(), False),
    StructField("target_path", StringType(), False),
    StructField("file_type", StringType(), False),
    StructField("delimiter", StringType(), False),
    StructField("header", BooleanType(), False),
    StructField("infer_schema", BooleanType(), False),
    StructField("primary_key", StringType(), False),
])

logger.info("Schema creation completed..")
metadata = [
    (
        "circuits",
        "/Users/arun/Desktop/DE/data/circuits.csv",
        "/Users/arun/Desktop/DE/raw/circuits",
        "csv",
        ",",
        True,
        True,
        "circuitId"
    ),
    (
        "drivers",
        "/Users/arun/Desktop/DE/data/drivers.csv",
        "/Users/arun/Desktop/DE/raw/drivers",
        "csv",
        ",",
        True,
        True,
        "driverId"
    ),
       (
        "status",
        "/Users/arun/Desktop/DE/data/status.csv",
        "/Users/arun/Desktop/DE/raw/status",
        "csv",
        ",",
        True,
        True,
        "statusId"
    ),
     (
        "seasons",
        "/Users/arun/Desktop/DE/data/seasons.csv",
        "/Users/arun/Desktop/DE/raw/seasons",
        "csv",
        ",",
        True,
        True,
        "seasonId"
    ),
    (
        "results",
        "/Users/arun/Desktop/DE/data/results.csv",
        "/Users/arun/Desktop/DE/raw/results",
        "csv",
        ",",
        True,
        True,
        "resultId,raceId,driverId,constructorId"
    ),
    (
        "races",
        "/Users/arun/Desktop/DE/data/races.csv",
        "/Users/arun/Desktop/DE/raw/races",
        "csv",
        ",",
        True,
        True,
        "raceId,circuitId"
    ),
    (
        "qualifying",
        "/Users/arun/Desktop/DE/data/qualifying.csv",
        "/Users/arun/Desktop/DE/raw/qualifying",
        "csv",
        ",",
        True,
        True,
        "qualifyId,raceId,driverId,constructorId"
    ),
    (
        "pitStops",
        "/Users/arun/Desktop/DE/data/pitStops.csv",
        "/Users/arun/Desktop/DE/raw/pitStops",
        "csv",
        ",",
        True,
        True,
        "raceId,driverId"
    ),
    (
        "lapTimes",
        "/Users/arun/Desktop/DE/data/lapTimes.csv",
        "/Users/arun/Desktop/DE/raw/lapTimes",
        "csv",
        ",",
        True,
        True,
        "raceId,driverId"
    ),
    (
        "driverStandings",
        "/Users/arun/Desktop/DE/data/driverStandings.csv",
        "/Users/arun/Desktop/DE/raw/driverStandings",
        "csv",
        ",",
        True,
        True,
        "driverStandingsId,raceId,driverId"
    ),
     (
        "constructorStandings",
        "/Users/arun/Desktop/DE/data/constructorStandings.csv",
        "/Users/arun/Desktop/DE/raw/constructorStandings",
        "csv",
        ",",
        True,
        True,
        "constructorStandingId"
    ),
      (
        "constructors",
        "/Users/arun/Desktop/DE/data/constructors.csv",
        "/Users/arun/Desktop/DE/raw/constructors",
        "csv",
        ",",
        True,
        True,
        "constructorStandingsId,raceId,constructorId"
    ),
    (
        "constructorResults",
        "/Users/arun/Desktop/DE/data/constructorResults.csv",
        "/Users/arun/Desktop/DE/raw/constructorResults",
        "csv",
        ",",
        True,
        True,
        "constructorResultId,raceId,constructorId",
    )
    

]

metadata_df = spark.createDataFrame(
    metadata,
    schema=metadata_schema
)
metadata_path = "/Users/arun/Desktop/DE/metadata/configtables/meta_data_table"

(
    metadata_df.write
    .format("parquet")
    .mode("overwrite")
    .save(metadata_path)
)
logger.info(f"Metadata table created and saved at: {metadata_path}..")