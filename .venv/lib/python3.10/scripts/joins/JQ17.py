#Display id, name, manager id and manager name of those employees who are allocated a computer and whose manager is also allocated a computer. Also,display the model of computer allocated to the employee and the manager.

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

    employee_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "employee.csv"))
        .load()
    )

    computer_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "computer.csv"))
        .load()
    )

    joined_df = employee_df.alias("e").join(employee_df.alias("m"),col("e.manager")==col("m.id"),"inner")\
        .join(computer_df.alias("c1"),col("m.compid")==col("c1.compid"),"inner")\
        .join(computer_df.alias("c2"),(col("c1.myear")==col("c2.myear"))&(col("c1.compid")!=col("c2.compid")),"inner")
    joined_df.select(col("e.id"),col("e.ename"),col("m.id").alias("mgr_id"),col("m.ename").alias("mgr_name"),col("c1.model").alias("m_model"),col("c2.model").alias("e_model")).show()
finally:
    spark.stop()
