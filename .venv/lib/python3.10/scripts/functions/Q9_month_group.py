#Display the month and number of quotations received in each month

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, date_format, month, to_date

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

    result_df=quotation_df.withColumn("month",month(date_format(to_date(col("qdate"),"dd/MM/yyyy"),"yyyy-MM-dd")))
    result_df.groupBy("month").count().show()

finally:
    spark.stop()
