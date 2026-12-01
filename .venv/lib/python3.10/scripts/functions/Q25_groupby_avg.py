#Display the job, deptno and average salary of employees belonging to department 10 or 20 and their salary is more than 2000 and average salary is more than 2500.

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col

my_conf = SparkConf()
my_conf.set("spark.app.name", "my first application")
my_conf.set("spark.master", "local[*]")

spark = SparkSession.builder.config(conf=my_conf).getOrCreate()

try:
    data_path = Path(__file__).resolve().parents[2] / "resources" / "emp.csv"

    emp_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("path", str(data_path))
        .load()
    )

    #emp_df.show()
    #job_df=emp_df.filter(((col("deptno")==10) | (col("deptno")==20)) & (col("salary")>2000))
    job_df=emp_df.filter((col("deptno").isin(10,20)) & (col("sal")>2000))
    job_df.groupBy("job","deptno").agg(avg("sal").alias("avg_salary")).filter(col("avg_salary")>2500).show()
finally:
    spark.stop()
