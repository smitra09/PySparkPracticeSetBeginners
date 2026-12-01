#Display manager name, category and category wise total quantity of items available in all retail outlet. Display manager name as 'No Manager' if no manager is appointed for the retail outlet.

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum

my_conf = SparkConf()
my_conf.set("spark.app.name", "my first application")
my_conf.set("spark.master", "local[*]")

spark = SparkSession.builder.config(conf=my_conf).getOrCreate()

try:
    resources_path = Path(__file__).resolve().parents[2] / "resources"

    retailoutlet_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "retailoutlet.csv"))
        .load()
    )

    item_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "item.csv"))
        .load()
    )

    empdetails_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "empdetails.csv"))
        .load()
    )

    retailstock_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "retailstock.csv"))
        .load()
    )

    joined_df = empdetails_df.join(retailoutlet_df,empdetails_df.empid==retailoutlet_df.managerid,"right")\
        .join(retailstock_df,on="roid",how="right").join(item_df,on="itemcode",how="right")
    joined_df.fillna(value="No Manager",subset=["empname"])\
        .groupBy("empname","category").agg(sum(col("qtyavailable")).alias("total_quantity")).show()
finally:
    spark.stop()
