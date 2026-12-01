#Retrieve the customer id, customer name, and customer type of those customers who are of the same customer type as that of customer id 2004. Do not display the record of customer id 2004 in the result.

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

    #customer_df = customer_df.filter(col("custid")== 2004)
    joined_df= customer_df.alias("c1").join(customer_df.alias("c2"),(col("c1.custtype")==col("c2.custtype")) & (col("c1.custid")!=col("c2.custid")),"inner")

    joined_df.select("c2.custid","c2.custname","c2.custtype").filter(col("c1.custid")== 2004).show(truncate=False)

finally:
    spark.stop()
