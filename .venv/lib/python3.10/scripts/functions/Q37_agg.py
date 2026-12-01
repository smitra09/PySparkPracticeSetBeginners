#Find the total quoted price as "total quoted price" for accepted quotations in the month of June.

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, date_format, month, sum, to_date

my_conf = SparkConf()
my_conf.set("spark.app.name", "my first application")
my_conf.set("spark.master", "local[*]")

spark = SparkSession.builder.config(conf=my_conf).getOrCreate()

try:
    data_path = Path(__file__).resolve().parents[2] / "resources" / "quotation.csv"

    quotation_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("path", str(data_path))
        .load()
    )

    quotation_df = quotation_df.withColumn("qdate_month",month(date_format(to_date(col("qdate"),"dd/MM/yyyy"),"yyyy-MM-dd")))
    quotation_df = quotation_df.filter((col("qstatus")=="Accepted") & (col("qdate_month")==6))
    quotation_df.agg(sum("quotedprice").alias("total_quoted_price")).show()
finally:
    spark.stop()
