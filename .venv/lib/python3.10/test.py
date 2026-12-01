#Write a query to display Product Id, Product Description and Category of those products whose category name is electronics. Do case insensitive comparison.

from itertools import count

#import col as col
from pyspark import SparkConf
from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import *

my_conf = SparkConf()
my_conf.set("spark.app.name", "my first application")
my_conf.set("spark.master","local[*]")

spark = SparkSession.builder.config(conf=my_conf).getOrCreate()

product_df = spark.read.format("csv")\
.option("header", True)\
.option("inferSchema", True)\
.option("path","product.csv")\
.load()

#product_df.printSchema()
#product_df.select("prodid","pdesc","category").filter(col("category").lower().isin(col("electronics"))).show()
result_df = product_df.select("prodid", "pdesc", "category").where(lower(col("category")) == "electronics")
result_df.show()