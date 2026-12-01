#Write a query to display the number of sales that were made in the last 40 months.

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_date, date_format, months_between, to_date

my_conf = SparkConf()
my_conf.set("spark.app.name", "my first application")
my_conf.set("spark.master", "local[*]")

spark = SparkSession.builder.config(conf=my_conf).getOrCreate()

try:
    data_path = Path(__file__).resolve().parents[2] / "resources" / "sale.csv"

    sale_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("path", str(data_path))
        .load()
    )

    #Convert the date format from dd/MM/yyyy to yyyy-MM-dd
    '''This code uses the to_date function to convert the string to a date type and then uses the date_format function to format it in 'yyyy-MM-dd' format. Replace 'your_dataframe' and 'date_str' with your actual DataFrame and column names.
    '''
    default_date_df = sale_df.withColumn("sldate_default",date_format(to_date("sldate","dd/MM/yyyy"),"yyyy-MM-dd"))
    result_df = default_date_df.withColumn("months_between",months_between(current_date(),"sldate_default"))
    count_result_df = result_df.filter(col("months_between")<=40).select("saleid").count()
    print(count_result_df)
    #default_date_df.select("saleid").filter(months_between(current_date(),"sldate_default")<=40).show()
finally:
    spark.stop()
