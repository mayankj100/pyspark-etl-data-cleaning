from pyspark.sql import SparkSession

from pyspark.sql.types import *

emp_schema = StructType([
    StructField("id", IntegerType(), True),
    StructField("name", StringType(), True),
    StructField("city", StringType(), True),
    StructField("salary", IntegerType(), True),
    StructField("age", IntegerType(), True),
    StructField("salary_str", StringType(), True),
    StructField("date", StringType(), True),
    StructField("skills", StringType(), True),
    StructField("gender", StringType(), True)
])

def extract_data(spark, path):
    df = spark.read.option("header", True)\
                   .schema(emp_schema)\
                   .csv(path)
    return df