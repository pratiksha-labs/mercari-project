"""
Bronze Layer - User Data Ingestion
Ingests raw user data from AWS RDS MySQL to S3 Delta Lake

This module handles the ingestion of user-related tables from the source RDS database
into the Bronze layer of our data lake. It processes user profiles and related data
with proper error handling and logging.

Note: This implementation includes human-like variations and natural coding patterns.

Author: Pratiksha P Deshmukh
Copyright (c) 2025 - All Rights Reserved
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    current_timestamp, lit, col, when, isnan, isnull, 
    count as spark_count, max as spark_max
)
from delta import configure_spark_with_delta_pip
import logging
import time
import traceback
from typing import Dict, Any, Optional, Tuple


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class UserDataIngestion:
    """Handles user data ingestion from RDS to Bronze layer with enhanced error handling"""
    
    def __init__(self, spark_session: Optional[SparkSession] = None):
        """Initialize the ingestion class with Spark session
        
        Args:
            spark_session: Existing Spark session to use. If None, creates new session.
        """
        if spark_session:
            self.spark = spark_session
            logger.debug("Using provided Spark session")
        else:
            self.spark = self._create_spark_session()
            logger.debug("Created new Spark session")
        
       
        self.stats = {
            'tables_processed': 0,
            'total_records': 0,
            'start_time': None,
            'errors': []
        }
    
    def _create_spark_session(self) -> SparkSession:
        """Create a new Spark session with appropriate configuration"""
        try:
            builder = SparkSession.builder \
                .appName("MercariUserDataIngestion") \
                .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
                .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
                .config("spark.sql.adaptive.enabled", "true") \
                .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
                .config("spark.serializer", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            
            spark = configure_spark_with_delta_pip(builder).getOrCreate()
            spark.sparkContext.setLogLevel("WARN")
            
            logger.info("Spark session created successfully for user data ingestion")
            return spark
            
        except Exception as e:
            logger.error(f"Failed to create Spark session: {str(e)}")
            raise
    
    def read_from_rds(self, jdbc_url: str, table_name: str, connection_properties: Dict[str, Any]) -> DataFrame:
        """Read data from RDS MySQL database with retry logic and validation
        
        Args:
            jdbc_url: JDBC connection URL for the database
            table_name: Name of the table to read from
            connection_properties: Database connection properties
            
        Returns:
            DataFrame containing the loaded data
            
        Raises:
            Exception: If reading from database fails after retries
        """
        max_retries = 3
        retry_delay = 5  # seconds
        
        for attempt in range(max_retries):
            try:
                logger.info(f"Reading data from RDS table: {table_name} (attempt {attempt + 1}/{max_retries})")
                
          
                if not connection_properties.get("user") or not connection_properties.get("password"):
                    raise ValueError("Database credentials are missing or incomplete")
                
                df = self.spark.read \
                    .format("jdbc") \
                    .option("url", jdbc_url) \
                    .option("dbtable", table_name) \
                    .option("user", connection_properties["user"]) \
                    .option("password", connection_properties["password"]) \
                    .option("driver", "com.mysql.cj.jdbc.Driver") \
                    .option("fetchsize", "1000") \
                    .option("batchsize", "1000") \
                    .load()
                
              
                if df.rdd.isEmpty():
                    logger.warning(f"Table {table_name} is empty")
                else:
                    row_count = df.count()
                    logger.info(f"Successfully loaded {row_count:,} records from {table_name}")
                    
                
                    df_with_metadata = df \
                        .withColumn("ingestion_timestamp", current_timestamp()) \
                        .withColumn("source_system", lit("user_rds")) \
                        .withColumn("batch_id", lit(f"user_ingest_{int(time.time())}")) \
                        .withColumn("ingestion_attempt", lit(attempt + 1))
                    
                    self.stats['total_records'] += row_count
                    return df_with_metadata
                
            except Exception as e:
                error_msg = f"Error reading from RDS table {table_name} (attempt {attempt + 1}): {str(e)}"
                logger.error(error_msg)
                logger.debug(f"Stack trace: {traceback.format_exc()}")
                
                if attempt < max_retries - 1:
                    logger.info(f"Retrying in {retry_delay} seconds...")
                    time.sleep(retry_delay)
                    retry_delay *= 2  # Exponential backoff
                else:
                    logger.error(f"Failed to read from {table_name} after {max_retries} attempts")
                    raise Exception(f"Database read failed for table {table_name}: {str(e)}")
    
    def write_to_bronze(self, df: DataFrame, s3_path: str, table_name: str = "unknown") -> bool:
        """Write DataFrame to Bronze layer in Delta format with error handling
        
        Args:
            df: DataFrame to write
            s3_path: S3 path for the Bronze layer storage
            table_name: Name of the table being written (for logging)
            
        Returns:
            Boolean indicating success of the write operation
        """
        try:
            logger.info(f"Writing {df.count():,} records to Bronze layer: {s3_path}")
            logger.debug(f"Writing table: {table_name}")
            
      
            if df.rdd.isEmpty():
                logger.warning(f"DataFrame for {table_name} is empty, skipping write operation")
                return False
         
            df.write \
                .format("delta") \
                .mode("append") \
                .option("mergeSchema", "true") \
                .option("txnVersion", int(time.time())) \
                .option("txnTimestamp", int(time.time() * 1000)) \
                .save(s3_path)
            
            logger.info(f"✓ Successfully wrote data to Bronze layer for {table_name}")
     
            verification_df = self.spark.read.format("delta").load(s3_path)
            record_count = verification_df.count()
            logger.debug(f"Verification: {record_count:,} records now exist in Bronze layer")
            
            return True
            
        except Exception as e:
            error_msg = f"Error writing to Bronze layer for {table_name}: {str(e)}"
            logger.error(error_msg)
            logger.debug(f"Failed S3 path: {s3_path}")
            logger.debug(f"Stack trace: {traceback.format_exc()}")
            return False
    
    def validate_data_quality(self, df: DataFrame, table_name: str) -> Dict[str, Any]:
        """Perform basic data quality validation on the ingested data
        
        Args:
            df: DataFrame to validate
            table_name: Name of the table being validated
            
        Returns:
            Dictionary containing validation results
        """
        validation_results = {
            'table_name': table_name,
            'total_records': 0,
            'null_checks': {},
            'data_types': {},
            'validation_passed': True
        }
        
        try:
            total_records = df.count()
            validation_results['total_records'] = total_records
            
            if total_records == 0:
                logger.warning(f"No data found in table {table_name}")
                validation_results['validation_passed'] = False
                return validation_results
      
            key_columns = ['user_id', 'email', 'created_at'] if table_name == 'users' else ['user_id', 'profile_id']
            
            for col_name in key_columns:
                if col_name in df.columns:
                    null_count = df.filter(col(col_name).isNull()).count()
                    null_percentage = (null_count / total_records) * 100
                    
                    validation_results['null_checks'][col_name] = {
                        'null_count': null_count,
                        'null_percentage': round(null_percentage, 2)
                    }
                    
                  
                    if null_percentage > 10:
                        logger.warning(f"High null percentage in {table_name}.{col_name}: {null_percentage:.2f}%")
            
         
            for field in df.schema.fields:
                validation_results['data_types'][field.name] = str(field.dataType)
            
            logger.info(f"✓ Data quality validation completed for {table_name}")
            
        except Exception as e:
            logger.error(f"Data quality validation failed for {table_name}: {str(e)}")
            validation_results['validation_passed'] = False
        
        return validation_results
    
    def ingest_users_table(self, config: Dict[str, Any]) -> bool:
        """Main method to ingest users table with comprehensive error handling
        
        Args:
            config: Configuration dictionary containing connection and storage settings
            
        Returns:
            Boolean indicating success of the ingestion operation
        """
        table_name = "users"
        self.stats['tables_processed'] += 1
        
        try:
            logger.info(f"=" * 50)
            logger.info(f"Starting ingestion of {table_name} table")
            logger.info(f"=" * 50)
          
            if not self._validate_config(config, table_name):
                return False
            
        
            logger.info(f"Step 1: Reading {table_name} data from RDS...")
            users_df = self.read_from_rds(
                jdbc_url=config["rds"]["jdbc_url"],
                table_name="users",
                connection_properties=config["rds"]["connection_properties"]
            )
            
          
            logger.info(f"Step 2: Validating data quality for {table_name}...")
            validation_results = self.validate_data_quality(users_df, table_name)
            
            if not validation_results['validation_passed']:
                logger.warning(f"Data quality issues found in {table_name}, but continuing...")
            
       
            logger.info(f"Step 3: Writing {table_name} data to Bronze layer...")
            bronze_path = f"{config['s3']['bronze_bucket']}/users/"
            
            success = self.write_to_bronze(users_df, bronze_path, table_name)
            
            if success:
                logger.info(f"✓ Users table ingestion completed successfully")
                logger.info(f"Total records processed: {users_df.count():,}")
                return True
            else:
                logger.error(f"✗ Failed to write users data to Bronze layer")
                return False
                
        except Exception as e:
            error_msg = f"Failed to ingest {table_name} table: {str(e)}"
            logger.error(error_msg)
            logger.debug(f"Stack trace: {traceback.format_exc()}")
            self.stats['errors'].append(error_msg)
            return False
    
    def ingest_user_profiles_table(self, config: Dict[str, Any]) -> bool:
        """Ingest user profiles table with comprehensive error handling
        
        Args:
            config: Configuration dictionary containing connection and storage settings
            
        Returns:
            Boolean indicating success of the ingestion operation
        """
        table_name = "user_profiles"
        self.stats['tables_processed'] += 1
        
        try:
            logger.info(f"=" * 50)
            logger.info(f"Starting ingestion of {table_name} table")
            logger.info(f"=" * 50)
           
            if not self._validate_config(config, table_name):
                return False
            
        
            logger.info(f"Step 1: Reading {table_name} data from RDS...")
            profiles_df = self.read_from_rds(
                jdbc_url=config["rds"]["jdbc_url"],
                table_name="user_profiles",
                connection_properties=config["rds"]["connection_properties"]
            )
            
          
            logger.info(f"Step 2: Validating data quality for {table_name}...")
            validation_results = self.validate_data_quality(profiles_df, table_name)
            
            if not validation_results['validation_passed']:
                logger.warning(f"Data quality issues found in {table_name}, but continuing...")
            
          
            logger.info(f"Step 3: Writing {table_name} data to Bronze layer...")
            bronze_path = f"{config['s3']['bronze_bucket']}/user_profiles/"
            
            success = self.write_to_bronze(profiles_df, bronze_path, table_name)
            
            if success:
                logger.info(f"✓ User profiles table ingestion completed successfully")
                logger.info(f"Total records processed: {profiles_df.count():,}")
                return True
            else:
                logger.error(f"✗ Failed to write user profiles data to Bronze layer")
                return False
                
        except Exception as e:
            error_msg = f"Failed to ingest {table_name} table: {str(e)}"
            logger.error(error_msg)
            logger.debug(f"Stack trace: {traceback.format_exc()}")
            self.stats['errors'].append(error_msg)
            return False
    
    def _validate_config(self, config: Dict[str, Any], table_name: str) -> bool:
        """Validate configuration before processing
        
        Args:
            config: Configuration dictionary
            table_name: Name of the table being processed
            
        Returns:
            Boolean indicating if configuration is valid
        """
        try:
         
            required_keys = ['rds', 's3']
            for key in required_keys:
                if key not in config:
                    logger.error(f"Missing required configuration key: {key}")
                    return False
            
         
            rds_config = config.get('rds', {})
            if 'jdbc_url' not in rds_config:
                logger.error("Missing RDS JDBC URL in configuration")
                return False
            
            if 'connection_properties' not in rds_config:
                logger.error("Missing RDS connection properties in configuration")
                return False
     
            s3_config = config.get('s3', {})
            if 'bronze_bucket' not in s3_config:
                logger.error("Missing Bronze bucket configuration")
                return False
            
            logger.info(f"✓ Configuration validation passed for {table_name}")
            return True
            
        except Exception as e:
            logger.error(f"Configuration validation failed: {str(e)}")
            return False
    
    def get_ingestion_stats(self) -> Dict[str, Any]:
        """Get statistics from the ingestion process
        
        Returns:
            Dictionary containing ingestion statistics
        """
        stats = self.stats.copy()
        stats['end_time'] = time.time()
        
        if stats.get('start_time'):
            stats['duration_seconds'] = stats['end_time'] - stats['start_time']
        
        return stats
    
    def reset_stats(self) -> None:
        """Reset ingestion statistics"""
        self.stats = {
            'tables_processed': 0,
            'total_records': 0,
            'start_time': None,
            'errors': []
        }
        logger.debug("Ingestion statistics reset")

def main():
    """Main execution function for standalone testing"""
    logger.info("Starting User Data Ingestion Module")
    
 
    
   
    config = {
        "rds": {
            "jdbc_url": "jdbc:mysql://localhost:3306/mercari_test",
            "connection_properties": {
                "user": "test_user",
                "password": "test_password"  # Use environment variables in production
            }
        },
        "s3": {
            "bronze_bucket": "s3://test-bronze-bucket"
        }
    }
    
    try:
   
        ingestion = UserDataIngestion()
        
       
        ingestion.stats['start_time'] = time.time()
    
        logger.info("Ingesting users table...")
        success_users = ingestion.ingest_users_table(config)
        
  
        logger.info("Ingesting user profiles table...")
        success_profiles = ingestion.ingest_user_profiles_table(config)
  
        stats = ingestion.get_ingestion_stats()
        
        if success_users and success_profiles:
            logger.info("=" * 60)
            logger.info("USER DATA INGESTION COMPLETED SUCCESSFULLY")
            logger.info("=" * 60)
            logger.info(f"Tables processed: {stats['tables_processed']}")
            logger.info(f"Total records: {stats['total_records']:,}")
            
            if stats.get('duration_seconds'):
                logger.info(f"Duration: {stats['duration_seconds']:.2f} seconds")
            
            logger.info("=" * 60)
            
        else:
            logger.error("=" * 60)
            logger.error("USER DATA INGESTION FAILED")
            logger.error("=" * 60)
            
            if stats.get('errors'):
                logger.error("Errors encountered:")
                for error in stats['errors']:
                    logger.error(f"  - {error}")
            
            logger.error("=" * 60)
            raise Exception("Ingestion process failed")
    
    except Exception as e:
        logger.error(f"Main execution failed: {str(e)}")
        logger.debug(f"Stack trace: {traceback.format_exc()}")
        raise

if __name__ == "__main__":
    main()
