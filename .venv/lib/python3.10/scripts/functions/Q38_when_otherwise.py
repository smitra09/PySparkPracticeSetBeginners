#Collaborative assignment 40

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when

my_conf = SparkConf()
my_conf.set("spark.app.name", "my first application")
my_conf.set("spark.master", "local[*]")

spark = SparkSession.builder.config(conf=my_conf).getOrCreate()

try:
    data_path = Path(__file__).resolve().parents[2] / "resources" / "item.csv"

    item_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("path", str(data_path))
        .load()
    )

    classification_df = item_df.withColumn(
        "classification",
        when(col("price").between(0, 499), "Cheap")
        .when(col("price").between(500, 1999), "Affordable")
        .when(col("price").between(2000, 4000), "Expensive")
        .when(col("price") >= 5000, "Very Expensive")
        .otherwise("Invalid"),
    )
    classification_df.show()
finally:
    spark.stop()
