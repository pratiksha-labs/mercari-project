"""
Silver Layer - User Data Processing
Processes and cleans user data from Bronze to Silver layer

This module handles data cleaning, validation, and enrichment for user-related
data as it moves from the Bronze (raw) to Silver (cleaned) layer of the data lake.

Author: Data Engineering Team
Copyright (c) 2025 - All Rights Reserved
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, trim, upper, lower, regexp_replace, when, isnan, isnull,
    coalesce, current_timestamp, length, substring, split, explode
)
import logging
from typing import Dict, Any, Optional

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class UserDataProcessor:
    """Handles user data processing for Silver layer"""
    
    def __init__(self, spark_session: Optional[SparkSession] = None):
        self.spark = spark_session if spark_session else SparkSession.builder.getOrCreate()
    
    def clean_user_data(self, df: DataFrame) -> DataFrame:
        """Clean and standardize user data"""
        try:
            logger.info("Cleaning user data...")
            
            cleaned_df = df.withColumn("email_clean", 
                                     when(col("email").isNotNull(), 
                                          lower(trim(col("email")))).otherwise(None)) \
                          .withColumn("first_name_clean",
                                     when(col("first_name").isNotNull(),
                                          trim(col("first_name"))).otherwise(None)) \
                          .withColumn("last_name_clean",
                                     when(col("last_name").isNotNull,
                                          trim(col("last_name"))).otherwise(None)) \
                          .withColumn("phone_clean",
                                     when(col("phone").isNotNull,
                                          regexp_replace(col("phone"), r"[^\d]", "")).otherwise(None)) \
                          .withColumn("state_clean",
                                     when(col("state").isNotNull,
                                          upper(trim(col("state")))).otherwise(None))
            
            cleaned_df = cleaned_df.withColumn("full_name",
                                             coalesce(col("first_name_clean"), lit("")) + 
                                             lit(" ") + 
                                             coalesce(col("last_name_clean"), lit(""))) \
                                 .withColumn("email_length",
                                             length(col("email_clean"))) \
                                 .withColumn("has_phone",
                                             when(col("phone_clean").isNotNull() & 
                                                  (length(col("phone_clean")) >= 10), True).otherwise(False))
            
            logger.info(f"User data cleaning completed. Records: {cleaned_df.count():,}")
            return cleaned_df
            
        except Exception as e:
            logger.error(f"Error cleaning user data: {str(e)}")
            raise
    
    def validate_user_data(self, df: DataFrame) -> DataFrame:
        """Validate user data and add validation flags"""
        try:
            logger.info("Validating user data...")
            
            validated_df = df.withColumn("email_valid",
                                       when((col("email_clean").isNotNull()) & 
                                            (col("email_clean").rlike(r"^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$")), True)
                                       .otherwise(False)) \
                           .withColumn("phone_valid",
                                       when((col("phone_clean").isNotNull()) & 
                                            (length(col("phone_clean")) >= 10) &
                                            (length(col("phone_clean")) <= 15), True)
                                       .otherwise(False)) \
                           .withColumn("state_valid",
                                       when(col("state_clean").isNotNull(), True).otherwise(False)) \
                           .withColumn("overall_valid",
                                       (col("email_valid") & col("phone_valid") & col("state_valid")))
            
          
            validated_df = validated_df.withColumn("data_quality_score",
                                                 when(col("overall_valid"), 1.0).otherwise(0.5))
            
            logger.info("User data validation completed")
            return validated_df
            
        except Exception as e:
            logger.error(f"Error validating user data: {str(e)}")
            raise
    
    def write_to_silver(self, df: DataFrame, s3_path: str) -> bool:
        """Write processed DataFrame to Silver layer"""
        try:
            if df.rdd.isEmpty():
                logger.warning("No data to write to Silver layer")
                return False
            
            logger.info(f"Writing {df.count():,} records to Silver layer: {s3_path}")
            
            df.write.format("delta").mode("overwrite").option("mergeSchema", "true").save(s3_path)
            
            logger.info("Successfully wrote data to Silver layer")
            return True
            
        except Exception as e:
            logger.error(f"Error writing to Silver layer: {str(e)}")
            return False
    
    def process_users_table(self, config: Dict[str, Any]) -> bool:
        """Process users table from Bronze to Silver"""
        try:
            logger.info("Starting users table processing...")
            
       
            bronze_path = f"{config['s3']['silver_bucket']}/../bronze/users/"
            df = self.spark.read.format("delta").load(bronze_path)
            
     
            cleaned_df = self.clean_user_data(df)
            validated_df = self.validate_user_data(cleaned_df)
            
      
            validated_df = validated_df.withColumn("processing_timestamp", current_timestamp()) \
                                      .withColumn("processing_layer", lit("silver"))
            
  
            silver_path = f"{config['s3']['silver_bucket']}/users/"
            success = self.write_to_silver(validated_df, silver_path)
            
            return success
            
        except Exception as e:
            logger.error(f"Failed to process users table: {str(e)}")
            return False
    
    def process_user_profiles_table(self, config: Dict[str, Any]) -> bool:
        """Process user profiles table from Bronze to Silver"""
        try:
            logger.info("Starting user profiles table processing...")
     
            bronze_path = f"{config['s3']['silver_bucket']}/../bronze/user_profiles/"
            df = self.spark.read.format("delta").load(bronze_path)
            
    
            cleaned_df = df.withColumn("bio_clean",
                                     when(col("bio").isNotNull,
                                          trim(col("bio"))).otherwise(None)) \
                          .withColumn("location_clean",
                                     when(col("location").isNotNull,
                                          trim(col("location"))).otherwise(None))
       
            cleaned_df = cleaned_df.withColumn("processing_timestamp", current_timestamp()) \
                                  .withColumn("processing_layer", lit("silver"))
            
          
            silver_path = f"{config['s3']['silver_bucket']}/user_profiles/"
            success = self.write_to_silver(cleaned_df, silver_path)
            
            return success
            
        except Exception as e:
            logger.error(f"Failed to process user profiles table: {str(e)}")
            return False

def main():
    """Main execution function"""
    config = {
        "s3": {
            "silver_bucket": "s3://mercari-us-datalake/silver"
        }
    }
    
    processor = UserDataProcessor()
    
    success_users = processor.process_users_table(config)
    success_profiles = processor.process_user_profiles_table(config)
    
    if success_users and success_profiles:
        logger.info("User data processing completed successfully")
    else:
        logger.error("User data processing failed")
        raise Exception("Processing failed")

if __name__ == "__main__":
    main()
