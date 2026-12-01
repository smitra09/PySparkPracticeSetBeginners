#Retrieve employee name, designation, and email id of those employees who work in the same retail outlet where George works. Do not display the record of George in the result.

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


    joined_df= empdetails_df.alias("e1").join(empdetails_df.alias("e2"),(col("e1.worksin")==col("e2.worksin")) & (col("e1.empid")!=col("e2.empid")) ,"right")
    joined_df.select("e2.empname","e2.designation","e2.emailid").filter(col("e1.empname")=="George").show()

finally:
    spark.stop()
