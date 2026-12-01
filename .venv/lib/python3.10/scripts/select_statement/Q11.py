#write a code in pyspark to display orderid, quotationid, status for orderdate between '1-Dec-2014' and '1-Jan-2015' 

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date

my_conf = SparkConf()
my_conf.set("spark.app.name", "my first application")
my_conf.set("spark.master", "local[*]")

spark = SparkSession.builder.config(conf=my_conf).getOrCreate()

try:
    resources_path = Path(__file__).resolve().parents[2] / "resources"

    orders_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "orders.csv"))
        .load()
    )

    #orders_df.show()
    date_df = orders_df.withColumn("orderdate",to_date(col("orderdate"),"dd/MM/yyyy"))
    date_df.select("orderid","quotationid","status").filter(col("orderdate").between('2014-12-01','2015-01-01')).show()
finally:
    spark.stop()
