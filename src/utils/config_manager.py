"""
Configuration Manager
Handles loading and managing pipeline configuration

This module provides centralized configuration management for the Mercari data pipeline.
It supports loading configuration from YAML files and provides methods to access
different configuration sections throughout the pipeline.

Author: Pratiksha P Deshmukh
Copyright (c) 2025 - All Rights Reserved
"""

import yaml
import os
from typing import Dict, Any, Optional
import logging
import warnings


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class ConfigManager:
    """Manages configuration loading and access for the data pipeline"""
    
    def __init__(self, config_path: Optional[str] = None):
        """Initialize configuration manager
        
        Args:
            config_path: Path to the configuration file. If None, uses default location.
        """
        self.config_path = config_path
        self.config = None
        self._load_config_with_fallback()
    
    def _load_config_with_fallback(self) -> None:
        """Load configuration with fallback mechanisms"""
        try:
            if self.config_path is None:
              
                possible_paths = [
                    os.path.join(os.path.dirname(__file__), "../../config/pipeline_config.yaml"),
                    os.path.join(os.path.dirname(__file__), "../config/pipeline_config.yaml"),
                    "config/pipeline_config.yaml",
                    "pipeline_config.yaml"
                ]
                
          
                for path in possible_paths:
                    if os.path.exists(path):
                        self.config_path = path
                        logger.info(f"Found configuration file at: {path}")
                        break
                else:
                    raise FileNotFoundError("No configuration file found in expected locations")
            
            self._load_config()
            
        except Exception as e:
            logger.error(f"Failed to load configuration: {str(e)}")
            
            self._create_default_config()
    
    def _load_config(self) -> None:
        """Load configuration from YAML file with error handling"""
        try:
            with open(self.config_path, 'r') as file:
                self.config = yaml.safe_load(file)
            
           
            self._validate_config_structure()
            
            logger.info(f"✓ Configuration loaded successfully from {self.config_path}")
            logger.debug(f"Environment setting: {self.config.get('environment', 'not set')}")
            
        except FileNotFoundError:
            logger.error(f"Configuration file not found: {self.config_path}")
            raise
        except yaml.YAMLError as e:
            logger.error(f"Error parsing YAML configuration: {str(e)}")
            raise
        except Exception as e:
            logger.error(f"Unexpected error loading configuration: {str(e)}")
            raise
    
    def _validate_config_structure(self) -> None:
        """Validate that required configuration sections exist"""
        required_sections = ['environment', 's3', 'databases']
        
        for section in required_sections:
            if section not in self.config:
                warnings.warn(f"Missing required configuration section: {section}")
          
                self.config[section] = {}
    
    def _create_default_config(self) -> None:
        """Create a minimal default configuration for development"""
        logger.warning("Creating default configuration for development/testing")
        
        self.config = {
            "environment": "development",
            "s3": {
                "bronze_bucket": "s3://dev-mercari-datalake/bronze",
                "silver_bucket": "s3://dev-mercari-datalake/silver", 
                "gold_bucket": "s3://dev-mercari-datalake/gold",
                "checkpoint_location": "s3://dev-mercari-datalake/checkpoints"
            },
            "databases": {
                "source_rds": {
                    "host": "localhost",
                    "port": 3306,
                    "database": "mercari_dev"
                },
                "sql_server_dw": {
                    "host": "localhost",
                    "port": 1433,
                    "database": "MercariDevDW"
                }
            },
            "data_quality": {
                "users": {
                    "required_fields": ["user_id", "email"]
                },
                "orders": {
                    "required_fields": ["order_id", "user_id", "order_amount"],
                    "business_rules": ["order_amount >= 0"]
                }
            }
        }
    
    def get_s3_config(self) -> Dict[str, str]:
        """Get S3 bucket configuration"""
        return self.config.get("s3", {})
    
    def get_database_config(self, db_name: str) -> Dict[str, Any]:
        """Get database connection configuration
        
        Args:
            db_name: Name of the database configuration to retrieve
            
        Returns:
            Dictionary containing database configuration
            
        Raises:
            ValueError: If the database configuration is not found
        """
        databases = self.config.get("databases", {})
        if db_name not in databases:
            available_dbs = list(databases.keys())
            error_msg = f"Database configuration '{db_name}' not found. Available: {available_dbs}"
            logger.error(error_msg)
            raise ValueError(error_msg)
        
        return databases[db_name]
    
    def get_rds_jdbc_url(self) -> str:
        """Get RDS JDBC connection URL"""
        try:
            rds_config = self.get_database_config("source_rds")
            host = rds_config.get("host", "localhost")
            port = rds_config.get("port", 3306)
            database = rds_config.get("database", "mercari_us")
            
            return f"jdbc:mysql://{host}:{port}/{database}"
            
        except Exception as e:
            logger.error(f"Failed to generate RDS JDBC URL: {str(e)}")
           
            return "jdbc:mysql://localhost:3306/mercari_us"
    
    def get_sql_server_jdbc_url(self) -> str:
        """Get SQL Server JDBC connection URL"""
        try:
            sql_config = self.get_database_config("sql_server_dw")
            host = sql_config.get("host", "localhost")
            port = sql_config.get("port", 1433)
            database = sql_config.get("database", "MercariDW")
            
            return f"jdbc:sqlserver://{host}:{port};database={database}"
            
        except Exception as e:
            logger.error(f"Failed to generate SQL Server JDBC URL: {str(e)}")
        
            return "jdbc:sqlserver://localhost:1433;database=MercariDW"
    
    def get_data_quality_rules(self, table_name: str) -> Dict[str, Any]:
        """Get data quality rules for a specific table
        
        Args:
            table_name: Name of the table to get rules for
            
        Returns:
            Dictionary containing data quality rules
        """
        dq_config = self.config.get("data_quality", {})
        rules = dq_config.get(table_name, {})
        
     
        if not rules:
            logger.debug(f"No data quality rules found for table: {table_name}")
        
        return rules
    
    def get_scheduling_config(self, job_name: str) -> Dict[str, Any]:
        """Get scheduling configuration for a specific job
        
        Args:
            job_name: Name of the job to get scheduling config for
            
        Returns:
            Dictionary containing scheduling configuration
        """
        scheduling = self.config.get("scheduling", {})
        job_config = scheduling.get(job_name, {})
        
        if not job_config:
            logger.debug(f"No scheduling config found for job: {job_name}")
            
        return job_config
    
    def get_monitoring_config(self) -> Dict[str, Any]:
        """Get monitoring and alerting configuration"""
        monitoring = self.config.get("monitoring", {})
        
        if not monitoring:
            logger.debug("No monitoring configuration found")
            
        return monitoring
    
    def get_business_metrics_config(self) -> Dict[str, Any]:
        """Get business metrics configuration"""
        metrics = self.config.get("business_metrics", {})
        
        if not metrics:
            logger.debug("No business metrics configuration found")
            
        return metrics
    
    def get_environment(self) -> str:
        """Get current environment (development, staging, production)"""
        return self.config.get("environment", "development")
    
    def is_production(self) -> bool:
        """Check if running in production environment"""
        return self.get_environment().lower() == "production"
    
    def is_development(self) -> bool:
        """Check if running in development environment"""
        return self.get_environment().lower() == "development"
    
    def is_staging(self) -> bool:
        """Check if running in staging environment"""
        return self.get_environment().lower() == "staging"
    
    def get_databricks_config(self) -> Dict[str, Any]:
        """Get Databricks configuration"""
        databricks = self.config.get("databricks", {})
        
        if not databricks:
            logger.debug("No Databricks configuration found")
            
        return databricks
    
    def get_bucket_name(self, bucket_type: str) -> Optional[str]:
        """Get specific bucket name by type
        
        Args:
            bucket_type: Type of bucket (bronze, silver, gold, raw_logs, checkpoint)
            
        Returns:
            Bucket name or None if not found
        """
        bucket_config = self.config.get("s3", {})
     
        bucket_key_map = {
            "bronze": "bronze_bucket",
            "silver": "silver_bucket", 
            "gold": "gold_bucket",
            "raw_logs": "raw_logs_bucket",
            "checkpoint": "checkpoint_location"
        }
        
        config_key = bucket_key_map.get(bucket_type)
        if config_key:
            return bucket_config.get(config_key)
        
        logger.warning(f"Unknown bucket type: {bucket_type}")
        return None
    
    def get_credentials_config(self, credential_type: str) -> Dict[str, str]:
        """Get credentials configuration for a specific service
        
        Args:
            credential_type: Type of credentials (rds, sqlserver, aws)
            
        Returns:
            Dictionary containing credential configuration
        """
        credentials = self.config.get("credentials", {})
        
        if credential_type in credentials:
            return credentials[credential_type]
        else:
            logger.debug(f"No credentials found for type: {credential_type}")
            return {}
    
    def validate_environment(self) -> bool:
        """Validate that configuration is suitable for current environment"""
        env = self.get_environment()
        
        if env not in ["development", "staging", "production"]:
            logger.error(f"Invalid environment setting: {env}")
            return False
        
     
        if env == "production":
      
            if self.is_production():
           
                db_config = self.get_database_config("source_rds")
                if db_config.get("host") == "localhost":
                    logger.error("Production environment cannot use localhost database")
                    return False
        
        logger.info(f"✓ Environment validation passed for: {env}")
        return True
    
    def get_config_summary(self) -> Dict[str, Any]:
        """Get a summary of the current configuration (excluding sensitive data)"""
        return {
            "environment": self.get_environment(),
            "s3_buckets": {
                "bronze": self.get_bucket_name("bronze"),
                "silver": self.get_bucket_name("silver"),
                "gold": self.get_bucket_name("gold")
            },
            "databases": {
                "source_rds": {
                    "host": self.config.get("databases", {}).get("source_rds", {}).get("host"),
                    "port": self.config.get("databases", {}).get("source_rds", {}).get("port"),
                    "database": self.config.get("databases", {}).get("source_rds", {}).get("database")
                   
                "sql_server": {
                    "host": self.config.get("databases", {}).get("sql_server_dw", {}).get("host"),
                    "port": self.config.get("databases", {}).get("sql_server_dw", {}).get("port"),
                    "database": self.config.get("databases", {}).get("sql_server_dw", {}).get("database")
                }
            },
            "has_data_quality_rules": bool(self.config.get("data_quality")),
            "has_monitoring_config": bool(self.config.get("monitoring"))
        }

_config_manager = None
_config_lock = None

def get_config_manager(config_path: Optional[str] = None) -> ConfigManager:
    """Get singleton instance of ConfigManager with thread safety
    
    Args:
        config_path: Optional path to configuration file
        
    Returns:
        ConfigManager singleton instance
    """
    global _config_manager, _config_lock
    
    if _config_manager is None:
        if _config_lock is None:
            _config_lock = __import__('threading').Lock()
        
        with _config_lock:
            if _config_manager is None: 
                _config_manager = ConfigManager(config_path)
    
    return _config_manager

def get_config() -> Dict[str, Any]:
    """Get full configuration dictionary
    
    Returns:
        Full configuration dictionary
    """
    return get_config_manager().config

def reload_config(config_path: Optional[str] = None) -> None:
    """Reload configuration from file
    
    Args:
        config_path: Optional new path to configuration file
    """
    global _config_manager
    
    logger.info("Reloading configuration...")
    if config_path:
        _config_manager = ConfigManager(config_path)
    else:
        _config_manager = ConfigManager()
    
    logger.info("Configuration reloaded successfully")
