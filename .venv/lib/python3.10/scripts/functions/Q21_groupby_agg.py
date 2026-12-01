#Display pymtmode and total number of payments for those payments which were paid before the year 2015 and the total number of payments should be more than 1.

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, date_format, to_date, when, year

my_conf = SparkConf()
my_conf.set("spark.app.name", "my first application")
my_conf.set("spark.master", "local[*]")

spark = SparkSession.builder.config(conf=my_conf).getOrCreate()

try:
    data_path = Path(__file__).resolve().parents[2] / "resources" / "orders.csv"

    orders_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("path", str(data_path))
        .load()
    )

    date_df = orders_df.withColumn(
        "pymtdate",
        date_format(
            to_date(
                when(col("pymtdate") != "NULL", col("pymtdate")),
                "dd/MM/yyyy",
            ),
            "yyyy-MM-dd",
        ),
    )
    year_df = date_df.withColumn(
        "year_pymtdate", year(col("pymtdate"))
    ).filter(col("year_pymtdate") < 2015)
    year_df.groupBy("pymtmode").agg(
        count("orderid").alias("payment_count")
    ).filter(col("payment_count") > 1).show()
finally:
    spark.stop()
