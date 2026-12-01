#List the department names that have more than one employee drawing salary more than 1500, working under it.

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count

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

    emp_df = emp_df.filter(col("sal") > 1500)
    joined_df = emp_df.join(dept_df,on="deptno",how="inner")
    joined_df.groupBy("dname").agg(count("empno").alias("count_emp")).filter(col("count_emp")>1).show()
finally:
    spark.stop()
