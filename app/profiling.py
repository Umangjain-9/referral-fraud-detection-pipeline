import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, when, countDistinct

def profile_data():
    """
    Initializes a SparkSession and profiles all 7 data tables.
    For each column, it calculates and prints:
    - Null Count
    - Distinct Value Count
    """
    spark = SparkSession.builder \
        .appName("DataProfiling") \
        .getOrCreate()

    print("--- Starting Data Profiling ---")

    table_names = [
        "lead_logs",
        "user_referrals",
        "user_referral_logs",
        "user_logs",
        "user_referral_statuses",
        "referral_rewards",
        "paid_transactions"
    ]

    data_path = "/app/data/"

    for table_name in table_names:
        print("\n" + "="*30)
        print(f"Profiling Table: {table_name}")
        print("="*30)

        try:
            df = spark.read.csv(f"{data_path}{table_name}.csv", header=True, inferSchema=True)

            total_rows = df.count()
            print(f"Total Rows: {total_rows}")
            if total_rows == 0:
                print("Table is empty. Skipping column profiling.")
                continue

            print("Schema:")
            df.printSchema()

            print("Column Profiles:")
            for column in df.columns:
                null_count = df.select(count(when(col(column).isNull(), column))).first()[0]
                distinct_count = df.select(countDistinct(column)).first()[0]
                
                print(f"  - Column '{column}':")
                print(f"    - Null Count: {null_count} ({(null_count / total_rows) * 100:.2f}%)")
                print(f"    - Distinct Values: {distinct_count}")

        except Exception as e:
            print(f"Error profiling table {table_name}: {e}")

    print("\n--- Data Profiling Complete ---")
    spark.stop()

if __name__ == "__main__":
    profile_data()