#Display the retailoutlet details like roid, location along with the employee details like empid and empname working in it. The details of retailoutlet should be displayed even if no employee is working in it.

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


    empdetails_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "empdetails.csv"))
        .load()
    )

    retailoutlet_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "retailoutlet.csv"))
        .load()
    )

    joined_df= empdetails_df.alias("e").join(retailoutlet_df.alias("r"),col("e.worksin")==col("r.roid"),"right")
    joined_df.select("empid","empname","roid","location").show()

finally:
    spark.stop()
