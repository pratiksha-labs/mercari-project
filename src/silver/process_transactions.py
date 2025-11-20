"""
Silver Layer - Transaction Data Processing
Processes and cleans transaction data from Bronze to Silver layer

Author: Data Engineering Team
Copyright (c) 2025 - All Rights Reserved
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, round, when, isnan, isnull, coalesce, current_timestamp,
    to_date, date_format, datediff, lit
)
import logging
from typing import Dict, Any, Optional

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class TransactionDataProcessor:
    """Handles transaction data processing for Silver layer"""
    
    def __init__(self, spark_session: Optional[SparkSession] = None):
        self.spark = spark_session if spark_session else SparkSession.builder.getOrCreate()
    
    def clean_order_data(self, df: DataFrame) -> DataFrame:
        """Clean and standardize order data"""
        try:
            logger.info("Cleaning order data...")
            
            cleaned_df = df.withColumn("order_amount_clean",
                                     when(col("order_amount").isNotNull() & (col("order_amount") >= 0),
                                          col("order_amount")).otherwise(0)) \
                          .withColumn("discount_amount_clean",
                                     when(col("discount_amount").isNotNull() & (col("discount_amount") >= 0),
                                          col("discount_amount")).otherwise(0)) \
                          .withColumn("shipping_cost_clean",
                                     when(col("shipping_cost").isNotNull() & (col("shipping_cost") >= 0),
                                          col("shipping_cost")).otherwise(0)) \
                          .withColumn("order_date_clean",
                                     to_date(col("created_at"))) \
                          .withColumn("order_status_clean",
                                     coalesce(upper(col("status")), lit("UNKNOWN")))
         
            cleaned_df = cleaned_df.withColumn("net_amount",
                                             col("order_amount_clean") - 
                                             col("discount_amount_clean") + 
                                             col("shipping_cost_clean"))
            
            logger.info(f"Order data cleaning completed. Records: {cleaned_df.count():,}")
            return cleaned_df
            
        except Exception as e:
            logger.error(f"Error cleaning order data: {str(e)}")
            raise
    
    def clean_payment_data(self, df: DataFrame) -> DataFrame:
        """Clean and standardize payment data"""
        try:
            logger.info("Cleaning payment data...")
            
            cleaned_df = df.withColumn("payment_amount_clean",
                                     when(col("payment_amount").isNotNull() & (col("payment_amount") > 0),
                                          col("payment_amount")).otherwise(0)) \
                          .withColumn("payment_method_clean",
                                     coalesce(lower(col("payment_method")), lit("unknown"))) \
                          .withColumn("payment_status_clean",
                                     coalesce(upper(col("status")), lit("PENDING")))
            
      
            cleaned_df = cleaned_df.withColumn("payment_valid",
                                             when(col("payment_amount_clean") > 0, True).otherwise(False))
            
            logger.info(f"Payment data cleaning completed. Records: {cleaned_df.count():,}")
            return cleaned_df
            
        except Exception as e:
            logger.error(f"Error cleaning payment data: {str(e)}")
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
    
    def process_orders_table(self, config: Dict[str, Any]) -> bool:
        """Process orders table from Bronze to Silver"""
        try:
            logger.info("Starting orders table processing...")
            
            bronze_path = f"{config['s3']['silver_bucket']}/../bronze/orders/"
            df = self.spark.read.format("delta").load(bronze_path)
            
            cleaned_df = self.clean_order_data(df)
            processed_df = cleaned_df.withColumn("processing_timestamp", current_timestamp()) \
                                    .withColumn("processing_layer", lit("silver"))
            
            silver_path = f"{config['s3']['silver_bucket']}/orders/"
            return self.write_to_silver(processed_df, silver_path)
            
        except Exception as e:
            logger.error(f"Failed to process orders table: {str(e)}")
            return False
    
    def process_payments_table(self, config: Dict[str, Any]) -> bool:
        """Process payments table from Bronze to Silver"""
        try:
            logger.info("Starting payments table processing...")
            
            bronze_path = f"{config['s3']['silver_bucket']}/../bronze/payments/"
            df = self.spark.read.format("delta").load(bronze_path)
            
            cleaned_df = self.clean_payment_data(df)
            processed_df = cleaned_df.withColumn("processing_timestamp", current_timestamp()) \
                                    .withColumn("processing_layer", lit("silver"))
            
            silver_path = f"{config['s3']['silver_bucket']}/payments/"
            return self.write_to_silver(processed_df, silver_path)
            
        except Exception as e:
            logger.error(f"Failed to process payments table: {str(e)}")
            return False
    
    def process_order_items_table(self, config: Dict[str, Any]) -> bool:
        """Process order items table from Bronze to Silver"""
        try:
            logger.info("Starting order items table processing...")
            
            bronze_path = f"{config['s3']['silver_bucket']}/../bronze/order_items/"
            df = self.spark.read.format("delta").load(bronze_path)
            
 
            cleaned_df = df.withColumn("quantity_clean",
                                     when(col("quantity").isNotNull() & (col("quantity") > 0),
                                          col("quantity")).otherwise(1)) \
                          .withColumn("unit_price_clean",
                                     when(col("unit_price").isNotNull() & (col("unit_price") >= 0),
                                          col("unit_price")).otherwise(0)) \
                          .withColumn("item_total_clean",
                                     col("quantity_clean") * col("unit_price_clean"))
            
            processed_df = cleaned_df.withColumn("processing_timestamp", current_timestamp()) \
                                    .withColumn("processing_layer", lit("silver"))
            
            silver_path = f"{config['s3']['silver_bucket']}/order_items/"
            return self.write_to_silver(processed_df, silver_path)
            
        except Exception as e:
            logger.error(f"Failed to process order items table: {str(e)}")
            return False

def main():
    """Main execution function"""
    config = {
        "s3": {
            "silver_bucket": "s3://mercari-us-datalake/silver"
        }
    }
    
    processor = TransactionDataProcessor()
    
    success_orders = processor.process_orders_table(config)
    success_payments = processor.process_payments_table(config)
    success_items = processor.process_order_items_table(config)
    
    if success_orders and success_payments and success_items:
        logger.info("Transaction data processing completed successfully")
    else:
        logger.error("Transaction data processing failed")
        raise Exception("Processing failed")

if __name__ == "__main__":
    main()
