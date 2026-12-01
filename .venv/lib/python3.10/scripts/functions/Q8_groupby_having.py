#Display product id, total quantity of products that have been sold more than once. Consider only those sale instances when the quantity was sold more than 1.

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, sum

my_conf = SparkConf()
my_conf.set("spark.app.name", "my first application")
my_conf.set("spark.master", "local[*]")

spark = SparkSession.builder.config(conf=my_conf).getOrCreate()

try:
    data_path = Path(__file__).resolve().parents[2] / "resources" / "saledetail.csv"

    saledetail_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("path", str(data_path))
        .load()
    )

    group_df = saledetail_df.filter(col("quantity")>1).groupby("prodid").agg(sum("quantity").alias("qtysold"),count("saleid").alias("salecount"))
    group_df.show()
    result_df= group_df.filter((col("salecount")>1)).select("prodid","qtysold")
    result_df.show()
finally:
    spark.stop()
