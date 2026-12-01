#Retrieve the orderid and the number of months between order date and payment date for all orders.

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, date_format, months_between, to_date, when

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

    orders_df = orders_df.withColumn(
        "orderdate",
        date_format(to_date(col("orderdate"), "dd/MM/yyyy"), "yyyy-MM-dd"),
    ).withColumn(
        "pymtdate",
        date_format(
            to_date(
                when(col("pymtdate") != "NULL", col("pymtdate")),
                "dd/MM/yyyy",
            ),
            "yyyy-MM-dd",
        ),
    )
    orders_df.withColumn(
        "no_of_months", months_between("orderdate", "pymtdate")
    ).select("orderid", "no_of_months").show()
finally:
    spark.stop()
