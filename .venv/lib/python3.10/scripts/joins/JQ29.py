#Exercise 17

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

    salesman_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "salesman.csv"))
        .load()
    )

    sale_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "sale.csv"))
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


    joined_df = salesman_df.join(sale_df,on="sid",how="left")\
        .join(saledetail_df,on="saleid",how="left")\
        .join(product_df,on="prodid",how="left")

    joined_df.groupBy("sid","sname")\
    .agg(sum(col("price") * col("quantity")).alias("tamount"),sum(col("price") * col("quantity")*col("discount")/100).alias("tdiscount"))\
        .fillna(value=0,subset=["tamount","tdiscount"]).show()


finally:
    spark.stop()
