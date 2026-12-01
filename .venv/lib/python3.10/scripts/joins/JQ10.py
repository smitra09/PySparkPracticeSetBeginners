#Display location, category and the total quantity sold location and category wise.

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum

my_conf = SparkConf()
my_conf.set("spark.app.name", "my first application")
my_conf.set("spark.master", "local[*]")

spark = SparkSession.builder.config(conf=my_conf).getOrCreate()

try:
    resources_path = Path(__file__).resolve().parents[2] / "resources"

    sale_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "sale.csv"))
        .load()
    )

    salesman_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "salesman.csv"))
        .load()
    )

    saledetail_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "saledetail.csv"))
        .load()
    )

    product_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "product.csv"))
        .load()
    )

    joined_df = salesman_df.join(sale_df,on="sid",how="inner")\
        .join(saledetail_df,on="saleid",how="inner")\
        .join(product_df,on="prodid",how="inner")

    joined_df.groupBy("location","category").agg(sum(col("quantity")).alias("total_quantity")).show()
finally:
    spark.stop()
