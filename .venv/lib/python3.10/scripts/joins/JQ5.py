#Display salesman id, salesman name and location of those salesman who are co-located.

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

my_conf = SparkConf()
my_conf.set("spark.app.name", "my first application")
my_conf.set("spark.master", "local[*]")

spark = SparkSession.builder.config(conf=my_conf).getOrCreate()

try:
    resources_path = Path(__file__).resolve().parents[2] / "resources"

    salesman_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "salesman.csv"))
        .load()
    )

    salesman_df.show()
    joined_df = salesman_df.alias("s1").join(salesman_df.alias("s2"),(col("s1.location") == col("s2.location")) & (col("s1.sid") != col("s2.sid") ),"inner")
    joined_df.select("s1.sid","s1.sname","s1.location").show()
finally:
    spark.stop()
