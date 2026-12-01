# Display details of salesmen whose name contains character 'e' and whose location contains character 'o'. Also, display salesmen whose name contains character 'a' and whose location contains character 'a'. Use UNION ALL clause for the same.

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

    salesman_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "salesman.csv"))
        .load()
    )

    df1 = salesman_df.select("sid","sname","location").filter((col("sname").like("%e%")&(col("location")).like("%o%")))
    df2 = salesman_df.select("sid","sname","location").filter((col("sname").like("%a%")&(col("location")).like("%a%")))

    df1.unionAll(df2).show()
finally:
    spark.stop()
