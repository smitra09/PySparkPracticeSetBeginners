#For each employee, iddentify the vehicle owned by them. Display ename and vehiclename for the same. Display name of employees even if they dont own any vehicle.

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession

my_conf = SparkConf()
my_conf.set("spark.app.name", "my first application")
my_conf.set("spark.master", "local[*]")

spark = SparkSession.builder.config(conf=my_conf).getOrCreate()

try:
    resources_path = Path(__file__).resolve().parents[2] / "resources"


    empvehicle_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "empvehicle.csv"))
        .load()
    )

    emp_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "emp.csv"))
        .load()
    )

    vehicle_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "vehicle.csv"))
        .load()
    )

    joined_df = emp_df.join(empvehicle_df,on="empno",how="left").join(vehicle_df,on="vehicleid",how="left")
    #joined_df.show()
    joined_df.select("ename","vehiclename").show()
finally:
    spark.stop()
