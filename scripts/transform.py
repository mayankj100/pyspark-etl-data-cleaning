from pyspark.sql.functions import *

def transform_data(df):

    # Remove duplicates
    df = df.dropDuplicates()

    # id should not be NULL
    df = df.filter(col("id").isNotNull())

    # Trim + normalize
    df = df.withColumn("name", trim(col("name"))) \
           .withColumn("city", trim(col("city")))

    # Empty → null
    df = df.replace("", None)

    # Normalize city
    df = df.withColumn(
    "city",
    when(col("city").isNotNull(), initcap(col("city"))).otherwise(None)
    )

    # Name validation (allow spaces)
    df = df.withColumn(
    "name_flag",
    when(col("name").rlike("^[A-Za-z ]+$"), "VALID").otherwise("INVALID")
    )

    # Salary cleaning
    df = df.withColumn(
        "salary_str_clean",
        when(col("salary_str").rlike("^[0-9]+$"), col("salary_str").cast("int"))
    )

    df = df.withColumn(
        "salary",
        when(col("salary").isNull(), col("salary_str_clean"))
        .otherwise(col("salary"))
    )

    # cast salary
    df = df.withColumn("salary", col("salary").cast("int"))

    # filter salary
    df = df.filter(col("salary") > 0)

    df = df.withColumn(
        "salary",
        when(col("salary") > 0, col("salary")).otherwise(None)
    )

    # Age validation
    df = df.withColumn(
        "age",
        when((col("age") > 18) & (col("age") < 60), col("age")).otherwise(None)
    )
    df = df.withColumn(
    "age_flag",
    when((col("age") > 18) & (col("age") < 60), "VALID").otherwise("INVALID")
    )

    # Date standardization
    df = df.withColumn(
        "date",
        coalesce(
            to_date(col("date"), "yyyy-MM-dd"),
            to_date(col("date"), "yyyy/MM/dd"),
            to_date(col("date"), "dd-MM-yyyy")
        )
    )
    df = df.filter(col("date").isNotNull())

    # Gender validation
    df = df.withColumn(
    "gender_flag",
    when(col("gender").isin("M", "F"), "VALID").otherwise("INVALID")
    )

    # Skills → array
    df = df.withColumn(
        "skills",
        when(col("skills").isNotNull(), split(col("skills"), r"\|"))
    )

    # Trim + clean skills
    df = df.withColumn(
        "skills",
        expr("filter(skills, x -> x is not null and x != '')")
    )

    df = df.filter(
    (col("name_flag") == "VALID") &
    (col("age_flag") == "VALID") &
    (col("gender_flag") == "VALID")
)

    return df.drop("salary_str", "salary_str_clean", "name_flag", "age_flag", "gender_flag")