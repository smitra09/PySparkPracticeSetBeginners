#Display the customer id and customer name of those customers who are co-located. Do not display the duplicate records/rows.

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

    customer_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "customer.csv"))
        .load()
    )

    joined_df= customer_df.alias("c1")\
        .join(customer_df.alias("c2"),(col("c1.address")==col("c2.address")) & (col("c1.custid")!=col("c2.custid")),"inner")
    joined_df.select("c1.custid","c1.custname").distinct().show()

finally:
    spark.stop()
