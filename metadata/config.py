from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, BooleanType

spark = (
    SparkSession.builder
    .appName("DE")
    .master("local[*]")
    .getOrCreate()
)

metadata_schema = StructType([
    StructField("table_name", StringType(), False),
    StructField("source_path", StringType(), False),
    StructField("target_path", StringType(), False),
    StructField("file_type", StringType(), False),
    StructField("delimiter", StringType(), False),
    StructField("header", BooleanType(), False),
    StructField("infer_schema", BooleanType(), False),
])

metadata = [
    (
        "circuits",
        "/Users/arun/Desktop/DE/data/circuits.csv",
        "/Users/arun/Desktop/DE/delta/circuits",
        "csv",
        ",",
        True,
        True,
    ),
    (
        "drivers",
        "/Users/arun/Desktop/DE/data/drivers.csv",
        "/Users/arun/Desktop/DE/delta/drivers",
        "csv",
        ",",
        True,
        True,
    ),
       (
        "status",
        "/Users/arun/Desktop/DE/data/status.csv",
        "/Users/arun/Desktop/DE/delta/status.csv",
        "csv",
        ",",
        True,
        True,
    ),
     (
        "seasons",
        "/Users/arun/Desktop/DE/data/seasons.csv",
        "/Users/arun/Desktop/DE/delta/seasons.csv",
        "csv",
        ",",
        True,
        True,
    ),
    (
        "results",
        "/Users/arun/Desktop/DE/data/results.csv",
        "/Users/arun/Desktop/DE/delta/results.csv",
        "csv",
        ",",
        True,
        True,
    ),
    (
        "races",
        "/Users/arun/Desktop/DE/data/races.csv",
        "/Users/arun/Desktop/DE/delta/races.csv",
        "csv",
        ",",
        True,
        True,
    ),
    (
        "qualifying",
        "/Users/arun/Desktop/DE/data/qualifying.csv",
        "/Users/arun/Desktop/DE/delta/qualifying.csv",
        "csv",
        ",",
        True,
        True,
    ),
    (
        "pitStops",
        "/Users/arun/Desktop/DE/data/pitStops.csv",
        "/Users/arun/Desktop/DE/delta/pitStops.csv",
        "csv",
        ",",
        True,
        True,
    ),
    (
        "lapTimes",
        "/Users/arun/Desktop/DE/data/lapTimes.csv",
        "/Users/arun/Desktop/DE/delta/lapTimes.csv",
        "csv",
        ",",
        True,
        True,
    ),
    (
        "driverStandings",
        "/Users/arun/Desktop/DE/data/driverStandings.csv",
        "/Users/arun/Desktop/DE/delta/driverStandings.csv",
        "csv",
        ",",
        True,
        True,
    ),
     (
        "constructorStandings",
        "/Users/arun/Desktop/DE/data/constructorStandings.csv",
        "/Users/arun/Desktop/DE/delta/constructorStandings.csv",
        "csv",
        ",",
        True,
        True,
    ),
      (
        "constructors",
        "/Users/arun/Desktop/DE/data/constructors.csv",
        "/Users/arun/Desktop/DE/delta/constructors.csv",
        "csv",
        ",",
        True,
        True,
    ),
    (
        "constructorResults",
        "/Users/arun/Desktop/DE/data/constructorResults.csv",
        "/Users/arun/Desktop/DE/delta/constructorResults.csv",
        "csv",
        ",",
        True,
        True,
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
metadata_df = (
    spark.read
    .format("parquet")
    .load(metadata_path)
)

metadata_df.show(truncate=False)