#Retrieve the orderid and the number of months between pymtdateand orderdate for all orders where the number of months is more than 0.1 and the payment has been done. Round off the number of months upto 2 decimal places.

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, date_format, months_between, round, to_date, when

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
    months_between_df = date_df.withColumn(
        "months_between",
        round(months_between(col("pymtdate"), col("orderdate")), 2),
    )
    months_between_df.select("orderid", "months_between").filter(
        col("months_between") > 0.1
    ).show()
finally:
    spark.stop()
