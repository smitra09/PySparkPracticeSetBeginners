#Retrieve the roid and location which does not have a Manager.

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

    retailoutlet_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "retailoutlet.csv"))
        .load()
    )

    retailoutlet_df.show()
    retailoutlet_df.select("roid", "location").filter(col("managerid").isNull()).show()
finally:
    spark.stop()
