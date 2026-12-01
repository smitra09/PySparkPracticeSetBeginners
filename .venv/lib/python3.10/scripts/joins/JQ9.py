'''Display the salesmen id, salesmen name, total sale amount and total discount by salesman who have made sales. 
The total sale amount and total discount should appear as 0(Zero) for those Salesmen who were not able to make any sale.
The sales amount for one sale can be calculated from price and quantity and discount. '''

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


    joined_df = salesman_df.join(sale_df,on="sid",how="left")\
        .join(saledetail_df,on="saleid",how="left")\
        .join(product_df,on="prodid",how="left")

    group_df = joined_df.groupBy("sid","sname")\
    .agg(sum(col("price")*col("quantity")).alias("tamount"),sum(col("price")*col("quantity")*col("discount")/100).alias("tdiscount"))\
        .orderBy(col("tdiscount").desc())

    group_df.na.fill(value=0).show()
finally:
    spark.stop()
