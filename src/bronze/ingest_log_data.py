"""
Bronze Layer - Log Data Ingestion
Ingests log data from AWS S3 to S3 Delta Lake Bronze layer

This module handles ingestion of clickstream and listing event logs from S3 storage
into the Bronze layer Delta Lake. It processes JSON log files partitioned by date.

Author: Pratiksha P Deshmukh
Copyright (c) 2025 - All Rights Reserved
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import current_timestamp, lit, col, from_json, schema_of_json, explode
from delta import configure_spark_with_delta_pip
import logging
from typing import Dict, Any, Optional
from datetime import datetime
import json

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class LogDataIngestion:
    """Handles log data ingestion from S3 to Bronze layer"""
    
    def __init__(self, spark_session: Optional[SparkSession] = None):
        self.spark = spark_session if spark_session else self._create_spark_session()
        self.stats = {'log_types_processed': 0, 'errors': []}
    
    def _create_spark_session(self) -> SparkSession:
        builder = SparkSession.builder \
            .appName("MercariLogIngestion") \
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        
        return configure_spark_with_delta_pip(builder).getOrCreate()
    
    def read_from_s3_logs(self, s3_path: str, date_partition: str, log_type: str) -> DataFrame:
        """Read log files from S3 with date partitioning"""
        try:
            logger.info(f"Reading {log_type} logs from {s3_path} for date {date_partition}")
            
       
            full_path = f"{s3_path}/{log_type}/{date_partition}/*"
            
       
            df = self.spark.read.option("multiline", "true").json(full_path)
            
         
            df = df.withColumn("log_date", lit(date_partition)) \
                   .withColumn("log_type", lit(log_type)) \
                   .withColumn("ingestion_timestamp", current_timestamp()) \
                   .withColumn("source_path", lit(full_path))
            
            record_count = df.count()
            logger.info(f"Loaded {record_count:,} {log_type} log records for {date_partition}")
            
            return df
            
        except Exception as e:
            logger.error(f"Error reading {log_type} logs from {s3_path}: {str(e)}")
         
            return self.spark.createDataFrame([], self.spark.sparkContext.emptyRDD())
    
    def write_to_bronze(self, df: DataFrame, s3_path: str, log_type: str) -> bool:
        """Write log DataFrame to Bronze layer"""
        try:
            if df.rdd.isEmpty():
                logger.warning(f"No {log_type} log data to write")
                return False
            
            logger.info(f"Writing {df.count():,} {log_type} log records to Bronze layer")
            
            df.write.format("delta").mode("append").option("mergeSchema", "true").save(s3_path)
            
            logger.info(f"✓ Successfully wrote {log_type} logs to Bronze layer")
            return True
            
        except Exception as e:
            logger.error(f"Error writing {log_type} logs to Bronze: {str(e)}")
            return False
    
    def process_clickstream_logs(self, df: DataFrame) -> DataFrame:
        """Process clickstream log data with basic transformations"""
        try:
       
            processed_df = df.withColumn("session_id_hash", 
                                       self.spark.functions.hash(col("session_id"))) \
                           .withColumn("is_mobile", 
                                       col("user_agent").rlike("(?i)mobile|android|iphone")) \
                           .withColumn("page_category", 
                                       self._extract_page_category(col("page_url")))
            
            return processed_df
            
        except Exception as e:
            logger.error(f"Error processing clickstream logs: {str(e)}")
            return df 
    
    def process_listing_events(self, df: DataFrame) -> DataFrame:
        """Process listing event log data with basic transformations"""
        try:
         
            processed_df = df.withColumn("event_type_category", 
                                       self._categorize_listing_event(col("event_type"))) \
                           .withColumn("listing_price_num", 
                                       col("listing_price").cast("double")) \
                           .withColumn("has_images", 
                                       (col("image_count") > 0).cast("boolean"))
            
            return processed_df
            
        except Exception as e:
            logger.error(f"Error processing listing events: {str(e)}")
            return df 
    
    def _extract_page_category(self, page_url_col):
        """Extract page category from URL"""
        return self.spark.functions.when(
            page_url_col.rlike("(?i)/listing/"), "listing"
        ).when(
            page_url_col.rlike("(?i)/search/"), "search"
        ).when(
            page_url_col.rlike("(?i)/category/"), "category"
        ).when(
            page_url_col.rlike("(?i)/home/"), "home"
        ).otherwise("other")
    
    def _categorize_listing_event(self, event_type_col):
        """Categorize listing events"""
        return self.spark.functions.when(
            event_type_col.isin("view", "click"), "engagement"
        ).when(
            event_type_col.isin("add_to_cart", "wishlist"), "interest"
        ).when(
            event_type_col.isin("purchase", "sold"), "transaction"
        ).otherwise("other")
    
    def ingest_clickstream_logs(self, config: Dict[str, Any], date_partition: str) -> bool:
        """Ingest clickstream logs for a specific date"""
        log_type = "clickstream"
        self.stats['log_types_processed'] += 1
        
        try:
            logger.info(f"Starting {log_type} logs ingestion for {date_partition}")
            
    
            s3_path = config["s3"]["raw_logs_bucket"]
            df = self.read_from_s3_logs(s3_path, date_partition, log_type)
            
            if df.rdd.isEmpty():
                logger.warning(f"No {log_type} log data found for {date_partition}")
                return True
            
          
            processed_df = self.process_clickstream_logs(df)
            
           
            bronze_path = f"{config['s3']['bronze_bucket']}/clickstream_logs/"
            return self.write_to_bronze(processed_df, bronze_path, log_type)
            
        except Exception as e:
            logger.error(f"Failed to ingest {log_type} logs: {str(e)}")
            self.stats['errors'].append(f"{log_type}: {str(e)}")
            return False
    
    def ingest_listing_events(self, config: Dict[str, Any], date_partition: str) -> bool:
        """Ingest listing event logs for a specific date"""
        log_type = "listing_events"
        self.stats['log_types_processed'] += 1
        
        try:
            logger.info(f"Starting {log_type} ingestion for {date_partition}")
            
        
            s3_path = config["s3"]["raw_logs_bucket"]
            df = self.read_from_s3_logs(s3_path, date_partition, log_type)
            
            if df.rdd.isEmpty():
                logger.warning(f"No {log_type} data found for {date_partition}")
                return True 
            
           
            processed_df = self.process_listing_events(df)
            
         
            bronze_path = f"{config['s3']['bronze_bucket']}/listing_events/"
            return self.write_to_bronze(processed_df, bronze_path, log_type)
            
        except Exception as e:
            logger.error(f"Failed to ingest {log_type}: {str(e)}")
            self.stats['errors'].append(f"{log_type}: {str(e)}")
            return False

def main():
    """Main execution function for testing"""
    config = {
        "s3": {
            "raw_logs_bucket": "s3://mercari-us-raw-logs",
            "bronze_bucket": "s3://mercari-us-datalake/bronze"
        }
    }
    
    ingestion = LogDataIngestion()
    test_date = datetime.now().strftime("%Y-%m-%d")
    
    success_clickstream = ingestion.ingest_clickstream_logs(config, test_date)
    success_listing = ingestion.ingest_listing_events(config, test_date)
    
    if success_clickstream and success_listing:
        logger.info("Log data ingestion completed successfully")
    else:
        logger.error("Log data ingestion failed")
        raise Exception("Log ingestion process failed")

if __name__ == "__main__":
    main()
