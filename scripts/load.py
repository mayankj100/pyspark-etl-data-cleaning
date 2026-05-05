from pyspark.sql.functions import concat_ws

def load_data(df):
    try:
        print("Schema:")
        df.printSchema()

        print("Sample Data:")
        df.show(5, truncate=False)

        count = df.count()
        print(f"Row count: {count}")

        if count == 0:
            print("DataFrame is empty. Skipping write.")
            return

        output_parquet = "data/processed/cleaned_data_parquet"
        output_csv = "data/processed/cleaned_data_csv"

        # -----------------------------
        # 1. Write Parquet (no change)
        # -----------------------------
        print("Writing to:", output_parquet)
        df.write.mode("overwrite").parquet(output_parquet)

        # -----------------------------
        # 2. Prepare for CSV
        # -----------------------------
        print("Writing to:", output_csv)
        df_csv = df.withColumn(
            "skills",
            concat_ws("|", "skills")   # convert array → string
        )

        df_csv.coalesce(1).write.mode("overwrite") \
                                .option("header", True) \
                                .csv(output_csv)

        print("Write successful!")

    except Exception as e:
        print("Write failed:", e)