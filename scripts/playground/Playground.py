#Reading CSV
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("DE").getOrCreate()
df = spark.read.parquet("/Users/arun/Desktop/DE/metadata/configtables/meta_data_table")
print(df.count())