#Reading CSV
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("DE").getOrCreate()
df = spark.read.csv("/Users/arun/Desktop/DE/data/circuits.csv", header=True, inferSchema=True)
df.show()