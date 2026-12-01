#Display name and salary of the employees, who are drawing salary more than 2000. Along with that display the department names in which they are working.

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


    emp_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "emp.csv"))
        .load()
    )

    dept_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "dept.csv"))
        .load()
    )

    emp_df = emp_df.filter(col("sal")>2000)
    joined_df = emp_df.join(dept_df,on="deptno",how="inner")
    joined_df.select("ename","sal","dname").show()
finally:
    spark.stop()
