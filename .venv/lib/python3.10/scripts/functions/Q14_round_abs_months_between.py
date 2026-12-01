#Write a query to display saleid, no of months between the sale date and today's date as "Month_Aged" for all the sales. Show the positive values for no of months and round upto 1 decimal places.

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import abs, col, current_date, date_format, months_between, round, to_date

my_conf = SparkConf()
my_conf.set("spark.app.name", "my first application")
my_conf.set("spark.master", "local[*]")

spark = SparkSession.builder.config(conf=my_conf).getOrCreate()

try:
    data_path = Path(__file__).resolve().parents[2] / "resources" / "sale.csv"

    sale_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("path", str(data_path))
        .load()
    )

    date_df = sale_df.withColumn("sldate",date_format(to_date(col("sldate"),"dd/MM/yyyy"),"yyyy-MM-dd"))
    date_df.withColumn("month_aged",round(abs(months_between(col("sldate"),current_date())),1)).select("saleid","month_aged").show()
finally:
    spark.stop()
