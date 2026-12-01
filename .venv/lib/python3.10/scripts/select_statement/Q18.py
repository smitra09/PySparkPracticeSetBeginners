#Retrieve the order details like orderid, quotationid, status, pymtdate for those orders where payments are not received.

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

    order_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "orders.csv"))
        .load()
    )

    order_df.select("orderid", "quotationid", "status", "pymtdate").filter(
        col("pymtdate").isNull()
    ).show()
finally:
    spark.stop()
