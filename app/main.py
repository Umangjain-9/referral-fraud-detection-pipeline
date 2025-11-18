import sys
from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import (
    col, when, lit, initcap, from_utc_timestamp, 
    month, year, current_timestamp, datediff,
    row_number, trim
)

def clean_col_names(df):
    """
    Cleans all column names in a DataFrame:
    - Trims leading/trailing whitespace
    - Replaces spaces with underscores
    - Converts to lowercase
    """
    new_columns = [trim(col(c)).alias(c.strip().replace(" ", "_").lower()) for c in df.columns]
    return df.select(*new_columns)

def main():
    spark = SparkSession.builder \
        .appName("ReferralFraudDetectionPipeline") \
        .getOrCreate()
    
    print("Spark session initialized.")
    
    data_path = "/app/data/"
    output_path = "/app/output/"

    print("Loading data...")
    try:
        lead_logs = clean_col_names(spark.read.csv(f"{data_path}lead_logs.csv", header=True, inferSchema=True))
        user_referrals = clean_col_names(spark.read.csv(f"{data_path}user_referrals.csv", header=True, inferSchema=True))
        user_referral_logs = clean_col_names(spark.read.csv(f"{data_path}user_referral_logs.csv", header=True, inferSchema=True))
        user_logs = clean_col_names(spark.read.csv(f"{data_path}user_logs.csv", header=True, inferSchema=True))
        user_referral_statuses = clean_col_names(spark.read.csv(f"{data_path}user_referral_statuses.csv", header=True, inferSchema=True))
        referral_rewards = clean_col_names(spark.read.csv(f"{data_path}referral_rewards.csv", header=True, inferSchema=True))
        paid_transactions = clean_col_names(spark.read.csv(f"{data_path}paid_transactions.csv", header=True, inferSchema=True))

        user_referral_statuses = user_referral_statuses \
            .withColumnRenamed("id", "status_id") \
            .withColumnRenamed("description", "status_description") \
            .withColumnRenamed("created_at", "status_created_at")

        referral_rewards = referral_rewards \
            .withColumnRenamed("id", "reward_id") \
            .withColumnRenamed("created_at", "reward_created_at")

        paid_transactions = paid_transactions \
            .withColumnRenamed("transaction_id", "pt_transaction_id") \
            .withColumnRenamed("transaction_status", "pt_transaction_status") \
            .withColumnRenamed("transaction_type", "pt_transaction_type") \
            .withColumnRenamed("transaction_at", "pt_transaction_at") \
            .withColumnRenamed("timezone_transaction", "pt_timezone_transaction") \
            .withColumnRenamed("transaction_location", "pt_transaction_location")

        user_logs = user_logs \
            .withColumnRenamed("id", "ul_id") \
            .withColumnRenamed("created_at", "ul_created_at") \
            .withColumnRenamed("is_deleted", "referrer_is_deleted")

        lead_logs = lead_logs \
            .withColumnRenamed("id", "ll_id") \
            .withColumnRenamed("created_at", "ll_created_at")

        user_referral_logs = user_referral_logs \
            .withColumnRenamed("id", "log_id") \
            .withColumnRenamed("created_at", "log_created_at") \
            .withColumnRenamed("is_reward_granted", "log_is_reward_granted")

    except Exception as e:
        print(f"Error loading data: {e}")
        spark.stop()
        sys.exit(1)
        
    print("Data loading complete.")
    print("Cleaning data...")

    log_window = Window.partitionBy("user_referral_id").orderBy(col("log_created_at").desc())
    user_referral_logs_latest = user_referral_logs \
        .withColumn("row_num", row_number().over(log_window)) \
        .filter(col("row_num") == 1).drop("row_num")

    user_window = Window.partitionBy("user_id").orderBy(col("ul_id").desc())
    user_logs_latest = user_logs \
        .withColumn("row_num", row_number().over(user_window)) \
        .filter(col("row_num") == 1).drop("row_num")

    print("Data cleaning complete.")
    print("Processing and joining tables...")

    df = user_referrals \
        .join(user_referral_statuses, 
              user_referrals.user_referral_status_id == user_referral_statuses.status_id, "left") \
        .join(referral_rewards, 
              user_referrals.referral_reward_id == referral_rewards.reward_id, "left") \
        .join(paid_transactions, 
              user_referrals.transaction_id == paid_transactions.pt_transaction_id, "left") \
        .join(user_logs_latest.alias("referrer_logs"), 
              user_referrals.referrer_id == col("referrer_logs.user_id"), "left") \
        .join(lead_logs, 
              (user_referrals.referee_id == lead_logs.lead_id) & 
              (user_referrals.referral_source == "Lead"), "left") \
        .join(user_referral_logs_latest, 
              user_referrals.referral_id == user_referral_logs_latest.user_referral_id, "left")

    df = df.withColumn("referral_at_local", 
                       from_utc_timestamp(col("referral_at"), col("referrer_logs.timezone_homeclub"))) \
           .withColumn("transaction_at_local", 
                       from_utc_timestamp(col("pt_transaction_at"), col("pt_timezone_transaction"))) \
           .withColumn("membership_expired_date_local", 
                       from_utc_timestamp(col("referrer_logs.membership_expired_date"), col("referrer_logs.timezone_homeclub"))) \
           .withColumn("reward_granted_at_local", 
                       when(col("log_is_reward_granted").cast("boolean") == True, 
                            from_utc_timestamp(col("log_created_at"), 
                                               col("referrer_logs.timezone_homeclub"))).otherwise(None)) \
           .withColumn("updated_at_local", 
                       from_utc_timestamp(col("updated_at"), col("referrer_logs.timezone_homeclub")))

    df = df.withColumn("referrer_name_clean", initcap(col("referrer_logs.name"))) \
           .withColumn("referee_name_clean", initcap(col("referee_name"))) \
           .withColumn("referral_status_clean", initcap(col("status_description"))) \
           .withColumn("transaction_status_clean", initcap(col("pt_transaction_status"))) \
           .withColumn("transaction_type_clean", initcap(col("pt_transaction_type")))

    df = df.withColumn("referral_source_category",
        when(col("referral_source") == 'User Sign Up', 'Online')
        .when(col("referral_source") == 'Draft Transaction', 'Offline')
        .when(col("referral_source") == 'Lead', col("source_category"))
        .otherwise(None)
    )
    print("Data processing complete.")
    print("Implementing business logic for fraud detection...")

    valid_c1 = (col("reward_value") > 0) & \
               (col("referral_status_clean") == "Berhasil") & \
               (col("transaction_id").isNotNull()) & \
               (col("transaction_status_clean") == "Paid") & \
               (col("transaction_type_clean") == "New") & \
               (col("transaction_at_local") > col("referral_at_local")) & \
               (month(col("transaction_at_local")) == month(col("referral_at_local"))) & \
               (year(col("transaction_at_local")) == year(col("referral_at_local"))) & \
               (col("membership_expired_date_local") > current_timestamp()) & \
               (col("referrer_is_deleted").cast("boolean") == False) & \
               (col("log_is_reward_granted").cast("boolean") == True)

    valid_c2 = (col("referral_status_clean").isin(["Menunggu", "Tidak Berhasil"])) & \
               (col("reward_value").isNull() | (col("reward_value") == 0))
    invalid_c1 = (col("reward_value") > 0) & (col("referral_status_clean") != "Berhasil")
    invalid_c2 = (col("reward_value") > 0) & (col("transaction_id").isNull())
    invalid_c3 = (col("reward_value").isNull() | (col("reward_value") == 0)) & \
                 (col("transaction_id").isNotNull()) & \
                 (col("transaction_status_clean") == "Paid") & \
                 (col("transaction_at_local") > col("referral_at_local"))
    invalid_c4 = (col("referral_status_clean") == "Berhasil") & \
                 (col("reward_value").isNull() | (col("reward_value") == 0))
    invalid_c5 = (col("transaction_at_local") < col("referral_at_local"))
    invalid_c6 = (col("referrer_logs.phone_number") == col("referee_phone"))
    all_valid_conditions = valid_c1 | valid_c2
    all_invalid_conditions = invalid_c1 | invalid_c2 | invalid_c3 | invalid_c4 | invalid_c5 | invalid_c6

    df = df.withColumn("is_business_logic_valid",
        when(all_invalid_conditions, lit(False))
        .when(all_valid_conditions, lit(True))
        .otherwise(lit(False)) 
    )
    print("Business logic implemented.")
    print("Generating final report...")
    
    final_report = df.select(
        col("log_id").alias("referral_details_id"),
        col("referral_id"),
        col("referral_source"),
        col("referral_source_category"),
        col("referral_at_local").alias("referral_at"),
        col("referrer_id"),
        col("referrer_name_clean").alias("referrer_name"),
        col("referrer_logs.phone_number").alias("referrer_phone_number"),
        col("referrer_logs.homeclub").alias("referrer_homeclub"),
        col("referee_id"),
        col("referee_name_clean").alias("referee_name"),
        col("referee_phone"),
        col("referral_status_clean").alias("referral_status"),
        datediff(col("reward_granted_at_local"), col("referral_at_local")).alias("num_reward_days"),
        col("transaction_id"),
        col("transaction_status_clean").alias("transaction_status"),
        col("transaction_at_local").alias("transaction_at"),
        col("pt_transaction_location").alias("transaction_location"),
        col("transaction_type_clean").alias("transaction_type"),
        col("updated_at_local").alias("updated_at"),
        col("reward_granted_at_local").alias("reward_granted_at"),
        col("is_business_logic_valid")
    )

    final_report = final_report.dropDuplicates(['referral_id'])
    final_report.coalesce(1).write.csv(
        f"{output_path}referral_fraud_report",
        header=True,
        mode="overwrite",
        timestampFormat="yyyy-MM-dd HH:mm:ss"
    )
    
    print(f"Report successfully saved to {output_path}referral_fraud_report")

    spark.stop()
    print("Spark session stopped.")

if __name__ == "__main__":
    main()