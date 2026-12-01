# Display the numeric part of each retail outlet ID using two approaches.
from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, regexp_extract, substring

my_conf = SparkConf()
my_conf.set("spark.app.name", "my first application")
my_conf.set("spark.master", "local[*]")

spark = SparkSession.builder.config(conf=my_conf).getOrCreate()

try:
    retailoutlet_path = (
        Path(__file__).resolve().parents[2] / "resources" / "retailoutlet.csv"
    )
    retailoutlet_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("path", str(retailoutlet_path))
        .load()
    )

    retailoutlet_df.select(
        substring(col("roid"), 2, 5).alias("numeric_roid")
    ).show()

    retailoutlet_df.withColumn(
        "numeric_part", regexp_extract(col("roid"), r"(\d+)", 1)
    ).select("numeric_part").show()
finally:
    spark.stop()
