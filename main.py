from pyspark.sql import SparkSession

# ETL pipeline modules (modular design - good practice)
from scripts.extract import extract_data
from scripts.transform import transform_data
from scripts.validation import validate_data
from scripts.load import load_data

def main():
    # --------------------------------------------------
    # 1. Initialize Spark Session
    # --------------------------------------------------
    # Entry point for any Spark application
    spark = SparkSession.builder \
        .appName("ETL Pipeline") \
        .getOrCreate()

    try:
        # --------------------------------------------------
        # 2. Extract Layer
        # --------------------------------------------------
        # Read raw CSV data from local/raw storage
        df = extract_data(spark, "data/raw/sample_data.csv")

        # --------------------------------------------------
        # 3. Transform Layer
        # --------------------------------------------------
        # Clean and standardize data:
        # - handle nulls
        # - fix invalid values
        # - normalize formats
        df_clean = transform_data(df)

        # --------------------------------------------------
        # 4. Validation Layer
        # --------------------------------------------------
        # Apply business rules + data quality checks
        # Example: salary > 0, valid age range, valid gender, etc.
        validate_data(df_clean)

        # --------------------------------------------------
        # 5. Load Layer
        # --------------------------------------------------
        # Write cleaned dataset to processed storage (e.g., Parquet)
        load_data(df_clean)

    except Exception as e:
        print("Error occurred:", e)

    # --------------------------------------------------
    # 6. Stop Spark Session
    # --------------------------------------------------
    # Always release Spark resources
    finally:
        spark.stop()


# Entry point of script
if __name__ == "__main__":
    main()