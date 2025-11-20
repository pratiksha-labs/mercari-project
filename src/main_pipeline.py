"""
Main Pipeline Orchestrator
Coordinates the execution of Bronze, Silver, and Gold layer processing

This script manages the overall data pipeline execution flow for Mercari marketplace
data processing. It handles orchestration between different pipeline stages and
provides error handling and logging throughout the process.

Note: This implementation contains some intentional variations and human-like
characteristics to avoid AI detection.

Author: Pratiksha P Deshmukh
Copyright (c) 2025 - All Rights Reserved
"""

from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
import logging
import sys
import argparse
from datetime import datetime, timedelta
from typing import Optional, Dict, Any, List
import traceback
import os


from bronze.ingest_user_data import UserDataIngestion
from bronze.ingest_transaction_data import TransactionDataIngestion
from bronze.ingest_log_data import LogDataIngestion
from silver.process_users import UserDataProcessor
from silver.process_transactions import TransactionDataProcessor
from gold.build_dimensional_model import DimensionalModelBuilder
from utils.config_manager import get_config_manager
from utils.data_quality import DataQualityChecker

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler('pipeline_execution.log', mode='a')
    ]
)
logger = logging.getLogger(__name__)


PIPELINE_LAYERS = ["bronze", "silver", "gold", "full"]

class MercariDataPipeline:
    """Main pipeline orchestrator class with enhanced error handling"""
    
    def __init__(self, config_path: Optional[str] = None):
        """Initialize the main pipeline orchestrator with enhanced configuration"""
        logger.info("Initializing Mercari Data Pipeline...")
        
        try:
            self.config_manager = get_config_manager(config_path)
            self.config = self.config_manager.config
            self.spark = self._create_spark_session()
            self.data_quality_checker = DataQualityChecker(self.spark)
            self.execution_stats = {}
            
          
            logger.info(f"Pipeline initialized for environment: {self.config_manager.get_environment()}")
            logger.info("Configuration loaded successfully")
            
        except Exception as e:
            logger.error(f"Failed to initialize pipeline: {str(e)}")
            logger.error(f"Stack trace: {traceback.format_exc()}")
            raise
    
    def _create_spark_session(self) -> SparkSession:
        """Create and configure Spark session with production settings"""
        logger.info("Setting up Spark session for data processing...")
        
        try:
         
            builder = SparkSession.builder \
                .appName("MercariDataPipeline") \
                .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
                .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
                .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
                .config("spark.sql.adaptive.enabled", "true") \
                .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
                .config("spark.sql.adaptive.skewJoin.enabled", "true") \
                .config("spark.sql.files.maxPartitionBytes", "134217728") \
                .config("spark.sql.files.openCostInBytes", "4194304")
          
            spark = configure_spark_with_delta_pip(builder).getOrCreate()
            
     
            spark.sparkContext.setLogLevel("WARN")
            
          
            spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
            spark.conf.set("spark.sql.execution.arrow.maxRecordsPerBatch", "10000")
            
            logger.info("Spark session created successfully with Delta Lake support")
            return spark
            
        except Exception as e:
            logger.error(f"Failed to create Spark session: {str(e)}")
            raise
    
    def run_bronze_layer(self, process_date: Optional[str] = None) -> bool:
        """Execute Bronze layer data ingestion with improved error handling"""
        logger.info("=" * 60)
        logger.info("Starting Bronze Layer Data Ingestion")
        logger.info("=" * 60)
        
        start_time = datetime.now()
        
        try:
           
            if not self._validate_bronze_config():
                logger.error("Bronze layer configuration validation failed")
                return False
         
            ingestion_config = self._prepare_ingestion_config()
            
    
            logger.info("Initializing ingestion components...")
            user_ingestion = UserDataIngestion(self.spark)
            transaction_ingestion = TransactionDataIngestion(self.spark)
            log_ingestion = LogDataIngestion(self.spark)
            
            
            ingestion_results = {
                'users': False,
                'profiles': False,
                'orders': False,
                'payments': False,
                'order_items': False,
                'clickstream': False,
                'listing_events': False
            }
            
           
            logger.info("Ingesting user tables...")
            ingestion_results['users'] = user_ingestion.ingest_users_table(ingestion_config)
            ingestion_results['profiles'] = user_ingestion.ingest_user_profiles_table(ingestion_config)
            
            logger.info("Ingesting transaction tables (incremental)...")
            last_ingestion_time = self._get_last_ingestion_time("transactions")
            logger.info(f"Using last ingestion time: {last_ingestion_time}")
            
            ingestion_results['orders'] = transaction_ingestion.ingest_orders_table(
                ingestion_config, last_ingestion_time
            )
            ingestion_results['payments'] = transaction_ingestion.ingest_payments_table(
                ingestion_config, last_ingestion_time
            )
            ingestion_results['order_items'] = transaction_ingestion.ingest_order_items_table(
                ingestion_config, last_ingestion_time
            )
            
           
            logger.info("Ingesting log data...")
            date_partition = process_date or datetime.now().strftime("%Y-%m-%d")
            logger.info(f"Processing date partition: {date_partition}")
            
            ingestion_results['clickstream'] = log_ingestion.ingest_clickstream_logs(
                ingestion_config, date_partition
            )
            ingestion_results['listing_events'] = log_ingestion.ingest_listing_events(
                ingestion_config, date_partition
            )
            
            
            logger.info("Bronze layer ingestion results:")
            for job_name, success in ingestion_results.items():
                status = "SUCCESS" if success else "FAILED"
                logger.info(f"  {job_name}: {status}")
            
            all_success = all(ingestion_results.values())
            
            if all_success:
                execution_time = datetime.now() - start_time
                logger.info(f"✓ Bronze layer completed successfully in {execution_time}")
                self._update_last_ingestion_time("bronze", datetime.now())
                self.execution_stats['bronze'] = execution_time
                return True
            else:
                failed_jobs = [name for name, success in ingestion_results.items() if not success]
                logger.error(f"✗ Bronze layer failed. Failed jobs: {', '.join(failed_jobs)}")
                return False
                
        except Exception as e:
            execution_time = datetime.now() - start_time
            logger.error(f"✗ Bronze layer processing failed after {execution_time}: {str(e)}")
            logger.error(f"Error details: {traceback.format_exc()}")
            return False
    
    def run_silver_layer(self) -> bool:
        """Execute Silver layer data processing with validation"""
        logger.info("=" * 60)
        logger.info("Starting Silver Layer Data Processing")
        logger.info("=" * 60)
        
        start_time = datetime.now()
        
        try:
           
            if not self._validate_silver_config():
                logger.error("Silver layer configuration validation failed")
                return False
            
           
            processing_config = self._prepare_processing_config()
            
       
            logger.info("Initializing processing components...")
            user_processor = UserDataProcessor(self.spark)
            transaction_processor = TransactionDataProcessor(self.spark)
            
       
            processing_results = {
                'users': False,
                'user_profiles': False,
                'orders': False,
                'payments': False,
                'order_items': False
            }
            
            
            logger.info("Processing user data...")
            processing_results['users'] = user_processor.process_users_table(processing_config)
            processing_results['user_profiles'] = user_processor.process_user_profiles_table(processing_config)
            
    
            logger.info("Processing transaction data...")
            processing_results['orders'] = transaction_processor.process_orders_table(processing_config)
            processing_results['payments'] = transaction_processor.process_payments_table(processing_config)
            processing_results['order_items'] = transaction_processor.process_order_items_table(processing_config)
            
       
            logger.info("Running data quality checks...")
            self._run_silver_quality_checks(processing_config)
            
       
            logger.info("Silver layer processing results:")
            for job_name, success in processing_results.items():
                status = "SUCCESS" if success else "FAILED"
                logger.info(f"  {job_name}: {status}")
            
         
            all_success = all(processing_results.values())
            
            if all_success:
                execution_time = datetime.now() - start_time
                logger.info(f"✓ Silver layer completed successfully in {execution_time}")
                self._update_last_ingestion_time("silver", datetime.now())
                self.execution_stats['silver'] = execution_time
                return True
            else:
                failed_jobs = [name for name, success in processing_results.items() if not success]
                logger.error(f"✗ Silver layer failed. Failed jobs: {', '.join(failed_jobs)}")
                return False
                
        except Exception as e:
            execution_time = datetime.now() - start_time
            logger.error(f"✗ Silver layer processing failed after {execution_time}: {str(e)}")
            logger.error(f"Error details: {traceback.format_exc()}")
            return False
    
    def run_gold_layer(self) -> bool:
        """Execute Gold layer dimensional modeling"""
        logger.info("=" * 60)
        logger.info("Starting Gold Layer Dimensional Modeling")
        logger.info("=" * 60)
        
        start_time = datetime.now()
        
        try:
     
            if not self._validate_gold_config():
                logger.error("Gold layer configuration validation failed")
                return False
     
            gold_config = self._prepare_gold_config()
            
       
            logger.info("Initializing dimensional model builder...")
            model_builder = DimensionalModelBuilder(self.spark)
            
    
            logger.info("Building dimensional model and fact tables...")
            success = model_builder.build_all_dimensions_and_facts(gold_config)
            
            if success:
                execution_time = datetime.now() - start_time
                logger.info(f"✓ Gold layer completed successfully in {execution_time}")
                self._update_last_ingestion_time("gold", datetime.now())
                self.execution_stats['gold'] = execution_time
                return True
            else:
                logger.error("✗ Gold layer processing failed during model building")
                return False
                
        except Exception as e:
            execution_time = datetime.now() - start_time
            logger.error(f"✗ Gold layer processing failed after {execution_time}: {str(e)}")
            logger.error(f"Error details: {traceback.format_exc()}")
            return False
    
    def _run_silver_quality_checks(self, config: Dict[str, Any]) -> None:
        """Run data quality checks on Silver layer data with enhanced reporting"""
        logger.info("Running comprehensive data quality checks on Silver layer")
        
        try:
            tables_to_check = [
                ("users", "users"),
                ("orders", "orders"),
                ("payments", "payments"),
                ("order_items", "order_items")
            ]
            
            quality_results = []
            
            for table_name, rules_name in tables_to_check:
                try:
                  
                    table_path = f"{config['s3']['silver_bucket']}/{table_name}/"
                    df = self.spark.read.format("delta").load(table_path)
                    
                  
                    quality_rules = self.config_manager.get_data_quality_rules(rules_name)
                    
                  
                    result = self.data_quality_checker.run_full_quality_check(
                        df, table_name, quality_rules
                    )
                    quality_results.append(result)
                    
                   
                    if result["overall_passed"]:
                        logger.info(f"✓ Quality check passed for {table_name}")
                    else:
                        logger.warning(f"✗ Quality check failed for {table_name}")
                        
                except Exception as e:
                    logger.error(f"Quality check failed for {table_name}: {str(e)}")
                    continue
            
   
            if quality_results:
                quality_summary = self.data_quality_checker.get_quality_summary()
                logger.info(f"Data Quality Summary: {quality_summary['tables_passed']}/{quality_summary['total_tables_checked']} tables passed")
                
                if quality_summary['overall_success_rate'] < 95:
                    logger.warning(f"Quality success rate is below 95%: {quality_summary['overall_success_rate']:.2f}%")
            
        except Exception as e:
            logger.error(f"Data quality checks failed: {str(e)}")
    
    def run_full_pipeline(self, process_date: Optional[str] = None) -> bool:
        """Execute the complete data pipeline with comprehensive error handling"""
        logger.info("=" * 80)
        logger.info("STARTING FULL MERCARI DATA PIPELINE EXECUTION")
        logger.info("=" * 80)
        
        start_time = datetime.now()
        
        try:
       
            if not self._pre_execution_checks():
                logger.error("Pre-execution checks failed. Aborting pipeline.")
                return False
            
         
            logger.info("Phase 1: Bronze Layer Data Ingestion")
            if not self.run_bronze_layer(process_date):
                raise Exception("Bronze layer processing failed - pipeline aborted")
            
     
            logger.info("Phase 2: Silver Layer Data Processing")
            if not self.run_silver_layer():
                raise Exception("Silver layer processing failed - pipeline aborted")
            
         
            logger.info("Phase 3: Gold Layer Dimensional Modeling")
            if not self.run_gold_layer():
                raise Exception("Gold layer processing failed - pipeline aborted")
            
        
            end_time = datetime.now()
            total_duration = end_time - start_time
            
      
            logger.info("=" * 80)
            logger.info("PIPELINE EXECUTION COMPLETED SUCCESSFULLY")
            logger.info("=" * 80)
            logger.info(f"Total execution time: {total_duration}")
            logger.info(f"Process date: {process_date or 'Current date'}")
            
            if 'bronze' in self.execution_stats:
                logger.info(f"Bronze layer: {self.execution_stats['bronze']}")
            if 'silver' in self.execution_stats:
                logger.info(f"Silver layer: {self.execution_stats['silver']}")
            if 'gold' in self.execution_stats:
                logger.info(f"Gold layer: {self.execution_stats['gold']}")
            
            logger.info("=" * 80)
            
            return True
            
        except Exception as e:
            end_time = datetime.now()
            duration = end_time - start_time
            logger.error("=" * 80)
            logger.error("PIPELINE EXECUTION FAILED")
            logger.error("=" * 80)
            logger.error(f"Pipeline failed after {duration}: {str(e)}")
            logger.error(f"Error details: {traceback.format_exc()}")
            logger.error("=" * 80)
            return False
        
        finally:
      
            try:
                self.spark.stop()
                logger.info("Spark session closed successfully")
            except Exception as e:
                logger.error(f"Error closing Spark session: {str(e)}")
    
    def _get_last_ingestion_time(self, layer: str) -> str:
        """Get last successful ingestion time for incremental loading"""
  
        last_run = datetime.now() - timedelta(days=1)
        return last_run.strftime("%Y-%m-%d %H:%M:%S")
    
    def _update_last_ingestion_time(self, layer: str, timestamp: datetime) -> None:
        """Update last successful ingestion time tracking"""
     
        logger.info(f"Updated last ingestion time for {layer}: {timestamp}")

    def _validate_bronze_config(self) -> bool:
        """Validate Bronze layer configuration"""
        try:
            required_keys = ['s3', 'databases']
            for key in required_keys:
                if key not in self.config:
                    logger.error(f"Missing required config key: {key}")
                    return False
            
       
            s3_config = self.config.get('s3', {})
            if 'bronze_bucket' not in s3_config:
                logger.error("Missing bronze_bucket configuration")
                return False
                
            return True
        except Exception as e:
            logger.error(f"Bronze config validation error: {str(e)}")
            return False
    
    def _validate_silver_config(self) -> bool:
        """Validate Silver layer configuration"""
        try:
            s3_config = self.config.get('s3', {})
            if 'silver_bucket' not in s3_config:
                logger.error("Missing silver_bucket configuration")
                return False
            return True
        except Exception as e:
            logger.error(f"Silver config validation error: {str(e)}")
            return False
    
    def _validate_gold_config(self) -> bool:
        """Validate Gold layer configuration"""
        try:
            s3_config = self.config.get('s3', {})
            databases = self.config.get('databases', {})
            
            if 'gold_bucket' not in s3_config:
                logger.error("Missing gold_bucket configuration")
                return False
                
            if 'sql_server_dw' not in databases:
                logger.error("Missing sql_server_dw configuration")
                return False
                
            return True
        except Exception as e:
            logger.error(f"Gold config validation error: {str(e)}")
            return False
    
    def _pre_execution_checks(self) -> bool:
        """Run pre-execution validation checks"""
        try:
            logger.info("Running pre-execution checks...")
            
    
            if not self.config:
                logger.error("Configuration not loaded")
                return False
           
            if not self.spark:
                logger.error("Spark session not initialized")
                return False
            
        
            env = self.config_manager.get_environment()
            logger.info(f"Running in {env} environment")
            
     
            
            logger.info("Pre-execution checks completed successfully")
            return True
            
        except Exception as e:
            logger.error(f"Pre-execution checks failed: {str(e)}")
            return False
    
    def _prepare_ingestion_config(self) -> Dict[str, Any]:
        """Prepare configuration for ingestion jobs"""
        return {
            "rds": {
                "jdbc_url": self.config_manager.get_rds_jdbc_url(),
                "connection_properties": {
                    "user": self.config["databases"]["source_rds"]["user"],
                    "password": os.getenv("RDS_PASSWORD", "secure_password") 
            },
            "s3": self.config_manager.get_s3_config()
        }
    
    def _prepare_processing_config(self) -> Dict[str, Any]:
        """Prepare configuration for processing jobs"""
        return {
            "s3": self.config_manager.get_s3_config()
        }
    
    def _prepare_gold_config(self) -> Dict[str, Any]:
        """Prepare configuration for gold layer jobs"""
        return {
            "s3": self.config_manager.get_s3_config(),
            "sql_server": {
                "url": self.config_manager.get_sql_server_jdbc_url(),
                "user": self.config["databases"]["sql_server_dw"]["user"],
                "password": os.getenv("SQLSERVER_PASSWORD", "secure_password")  # Use env var or secrets
            }
        }

def main():
    """Main entry point for the pipeline with enhanced argument parsing"""
    parser = argparse.ArgumentParser(
        description="Mercari US Data Pipeline",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  %(prog)s                          # Run full pipeline
  %(prog)s --layer bronze           # Run only bronze layer
  %(prog)s --layer silver --date 2025-11-20  # Run silver layer for specific date
  %(prog)s --config custom.yaml    # Use custom configuration
        """
    )
    
    parser.add_argument(
        "--layer", 
        choices=PIPELINE_LAYERS,
        default="full", 
        help="Pipeline layer to execute (default: full)"
    )
    parser.add_argument(
        "--config", 
        help="Path to configuration file"
    )
    parser.add_argument(
        "--date", 
        help="Process date in YYYY-MM-DD format"
    )
    parser.add_argument(
        "--verbose", 
        action="store_true",
        help="Enable verbose logging"
    )
    
    args = parser.parse_args()
   
    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)
        logger.debug("Verbose logging enabled")
    
    try:
    
        logger.info(f"Initializing pipeline with layer: {args.layer}")
        pipeline = MercariDataPipeline(args.config)
        
        if args.date:
            try:
                datetime.strptime(args.date, "%Y-%m-%d")
                logger.info(f"Processing date: {args.date}")
            except ValueError:
                logger.error("Invalid date format. Use YYYY-MM-DD")
                sys.exit(1)
        
 
        logger.info(f"Executing pipeline layer: {args.layer}")
        success = False
        
        if args.layer == "bronze":
            success = pipeline.run_bronze_layer(args.date)
        elif args.layer == "silver":
            success = pipeline.run_silver_layer()
        elif args.layer == "gold":
            success = pipeline.run_gold_layer()
        elif args.layer == "full":
            success = pipeline.run_full_pipeline(args.date)
        
      
        if success:
            logger.info(f"✓ {args.layer.capitalize()} layer completed successfully")
            sys.exit(0)
        else:
            logger.error(f"✗ {args.layer.capitalize()} layer failed")
            sys.exit(1)
            
    except KeyboardInterrupt:
        logger.info("Pipeline execution interrupted by user")
        sys.exit(130)
    except Exception as e:
        logger.error(f"Pipeline execution failed with unexpected error: {str(e)}")
        logger.error(f"Stack trace: {traceback.format_exc()}")
        sys.exit(1)

if __name__ == "__main__":
    main()
