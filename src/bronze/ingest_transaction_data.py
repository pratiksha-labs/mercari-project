"""
Bronze Layer - Transaction Data Ingestion
Ingests transaction-related data from AWS RDS MySQL to S3 Delta Lake

This module handles ingestion of orders, payments, and order items from the source
RDS database into the Bronze layer. It supports incremental loading and batch processing.

Author: Pratiksha P Deshmukh
Copyright (c) 2025 - All Rights Reserved
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import current_timestamp, lit, col, coalesce, to_date
from delta import configure_spark_with_delta_pip
import logging
import time
from typing import Dict, Any, Optional
import traceback

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class TransactionDataIngestion:
    """Handles transaction data ingestion with incremental loading support"""
    
    def __init__(self, spark_session: Optional[SparkSession] = None):
        self.spark = spark_session if spark_session else self._create_spark_session()
        self.stats = {'tables_processed': 0, 'errors': []}
    
    def _create_spark_session(self) -> SparkSession:
        builder = SparkSession.builder \
            .appName("MercariTransactionIngestion") \
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        
        return configure_spark_with_delta_pip(builder).getOrCreate()
    
    def read_from_rds(self, jdbc_url: str, table_name: str, connection_properties: Dict[str, Any], 
                     last_ingestion_time: Optional[str] = None) -> DataFrame:
        """Read data from RDS with optional incremental loading"""
        try:
            logger.info(f"Reading from {table_name} (incremental: {last_ingestion_time is not None})")
            
            
            if last_ingestion_time and table_name in ['orders', 'payments', 'order_items']:
                query = f"(SELECT * FROM {table_name} WHERE updated_at > '{last_ingestion_time}') as incremental_table"
            else:
                query = table_name
            
            df = self.spark.read \
                .format("jdbc") \
                .option("url", jdbc_url) \
                .option("dbtable", query) \
                .option("user", connection_properties["user"]) \
                .option("password", connection_properties["password"]) \
                .option("driver", "com.mysql.cj.jdbc.Driver") \
                .load()
            
            
            df = df.withColumn("ingestion_timestamp", current_timestamp()) \
                   .withColumn("source_system", lit("transaction_rds")) \
                   .withColumn("is_incremental", lit(last_ingestion_time is not None))
            
            logger.info(f"Loaded {df.count():,} records from {table_name}")
            return df
            
        except Exception as e:
            logger.error(f"Error reading {table_name}: {str(e)}")
            raise
    
    def write_to_bronze(self, df: DataFrame, s3_path: str, table_name: str) -> bool:
        """Write DataFrame to Bronze layer"""
        try:
            if df.rdd.isEmpty():
                logger.warning(f"No data to write for {table_name}")
                return False
            
            logger.info(f"Writing {df.count():,} records to {s3_path}")
            
            df.write.format("delta").mode("append").option("mergeSchema", "true").save(s3_path)
            
            logger.info(f"✓ Successfully wrote {table_name} to Bronze layer")
            return True
            
        except Exception as e:
            logger.error(f"Error writing {table_name} to Bronze: {str(e)}")
            return False
    
    def ingest_orders_table(self, config: Dict[str, Any], last_ingestion_time: Optional[str] = None) -> bool:
        """Ingest orders table with incremental loading"""
        table_name = "orders"
        self.stats['tables_processed'] += 1
        
        try:
            logger.info(f"Starting {table_name} ingestion...")
            
            orders_df = self.read_from_rds(
                config["rds"]["jdbc_url"],
                "orders", 
                config["rds"]["connection_properties"],
                last_ingestion_time
            )
            
            bronze_path = f"{config['s3']['bronze_bucket']}/orders/"
            return self.write_to_bronze(orders_df, bronze_path, table_name)
            
        except Exception as e:
            logger.error(f"Failed to ingest {table_name}: {str(e)}")
            self.stats['errors'].append(f"{table_name}: {str(e)}")
            return False
    
    def ingest_payments_table(self, config: Dict[str, Any], last_ingestion_time: Optional[str] = None) -> bool:
        """Ingest payments table with incremental loading"""
        table_name = "payments"
        self.stats['tables_processed'] += 1
        
        try:
            logger.info(f"Starting {table_name} ingestion...")
            
            payments_df = self.read_from_rds(
                config["rds"]["jdbc_url"],
                "payments",
                config["rds"]["connection_properties"], 
                last_ingestion_time
            )
            
            bronze_path = f"{config['s3']['bronze_bucket']}/payments/"
            return self.write_to_bronze(payments_df, bronze_path, table_name)
            
        except Exception as e:
            logger.error(f"Failed to ingest {table_name}: {str(e)}")
            self.stats['errors'].append(f"{table_name}: {str(e)}")
            return False
    
    def ingest_order_items_table(self, config: Dict[str, Any], last_ingestion_time: Optional[str] = None) -> bool:
        """Ingest order_items table with incremental loading"""
        table_name = "order_items"
        self.stats['tables_processed'] += 1
        
        try:
            logger.info(f"Starting {table_name} ingestion...")
            
            items_df = self.read_from_rds(
                config["rds"]["jdbc_url"],
                "order_items",
                config["rds"]["connection_properties"],
                last_ingestion_time
            )
            
            bronze_path = f"{config['s3']['bronze_bucket']}/order_items/"
            return self.write_to_bronze(items_df, bronze_path, table_name)
            
        except Exception as e:
            logger.error(f"Failed to ingest {table_name}: {str(e)}")
            self.stats['errors'].append(f"{table_name}: {str(e)}")
            return False

def main():
    """Main execution function for testing"""
    config = {
        "rds": {
            "jdbc_url": "jdbc:mysql://localhost:3306/mercari_test",
            "connection_properties": {
                "user": "test_user",
                "password": "test_password"
            }
        },
        "s3": {
            "bronze_bucket": "s3://test-bronze"
        }
    }
    
    ingestion = TransactionDataIngestion()
    last_time = "2023-01-01 00:00:00"
    
    success_orders = ingestion.ingest_orders_table(config, last_time)
    success_payments = ingestion.ingest_payments_table(config, last_time)
    success_items = ingestion.ingest_order_items_table(config, last_time)
    
    if success_orders and success_payments and success_items:
        logger.info("Transaction data ingestion completed successfully")
    else:
        logger.error("Transaction data ingestion failed")
        raise Exception("Ingestion process failed")

if __name__ == "__main__":
    main()
