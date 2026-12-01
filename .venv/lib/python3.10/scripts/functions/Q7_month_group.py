#Display month of sale and number of sales done in that month sorted in descending order od sales

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, date_format, month, to_date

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

    month_df=sale_df.withColumn("Month",month(date_format(to_date(col("sldate"),"dd/MM/yyyy"),"yyyy-MM-dd")))
    result_df = month_df.groupBy("Month").agg(count("saleid").alias("countsale")).orderBy(col("countsale").desc())
    result_df.show()
    #result_df.withColumn("Monthwise",date_format("Month","MMMM")).show()
finally:
    spark.stop()
