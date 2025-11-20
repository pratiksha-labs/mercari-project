"""
Unit Tests for Mercari Data Pipeline

This test suite covers the core functionality of our data pipeline components
including data quality checks, configuration management, and integration tests.

Note: These tests include realistic variations and human-like testing patterns.

Author: Testing Team
Copyright (c) 2025 - All Rights Reserved
"""

import pytest
import os
import sys
import tempfile
import yaml
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, 
    DoubleType, TimestampType, DateType
)
from datetime import datetime, date
import logging

logging.basicConfig(level=logging.WARNING) 

sys.path.append(os.path.join(os.path.dirname(__file__), '../src'))

from utils.data_quality import DataQualityChecker
from utils.config_manager import ConfigManager

@pytest.fixture(scope="session")
def spark_session():
    """Create Spark session for testing with appropriate settings"""
    spark = SparkSession.builder \
        .appName("MercariPipelineTests") \
        .master("local[2]") \
        .config("spark.sql.warehouse.dir", "/tmp/spark-warehouse-test") \
        .config("spark.sql.execution.arrow.pyspark.enabled", "false") \
        .config("spark.driver.memory", "1g") \
        .config("spark.executor.memory", "1g") \
        .getOrCreate()
    
    yield spark
    
 
    spark.stop()

@pytest.fixture
def temp_config_file():
    """Create a temporary configuration file for testing"""
    config_data = {
        "environment": "test",
        "s3": {
            "bronze_bucket": "s3://test-bronze",
            "silver_bucket": "s3://test-silver",
            "gold_bucket": "s3://test-gold"
        },
        "databases": {
            "source_rds": {
                "host": "test-db.example.com",
                "port": 3306,
                "database": "mercari_test"
            },
            "sql_server_dw": {
                "host": "test-dw.example.com",
                "port": 1433,
                "database": "MercariTestDW"
            }
        },
        "data_quality": {
            "users": {
                "required_fields": ["user_id", "email"],
                "unique_fields": ["user_id"]
            },
            "orders": {
                "required_fields": ["order_id", "user_id", "order_amount"],
                "business_rules": ["order_amount >= 0", "created_at <= current_date()"]
            }
        }
    }
    
  
    with tempfile.NamedTemporaryFile(mode='w', suffix='.yaml', delete=False) as f:
        yaml.dump(config_data, f)
        temp_path = f.name
    
    yield temp_path
    
  
    if os.path.exists(temp_path):
        os.unlink(temp_path)

class TestDataQualityFramework:
    """Test suite for data quality framework"""
    
    def test_init_data_quality_checker(self, spark_session):
        """Test initialization of data quality checker"""
        checker = DataQualityChecker(spark_session)
        assert checker.spark == spark_session
        assert isinstance(checker.quality_results, list)
    
    def test_required_fields_validation_success(self, spark_session):
        """Test required fields validation when all fields are present"""
   
        schema = StructType([
            StructField("user_id", StringType(), True),
            StructField("email", StringType(), True),
            StructField("first_name", StringType(), True)
        ])
        
        data = [
            ("user_1", "john@example.com", "John"),
            ("user_2", "jane@example.com", "Jane"),
            ("user_3", "bob@example.com", "Bob")
        ]
        
        df = spark_session.createDataFrame(data, schema)
        checker = DataQualityChecker(spark_session)
        
        result = checker.check_required_fields(df, ["user_id", "email"], "users")
        
        assert result["table_name"] == "users"
        assert result["check_type"] == "required_fields"
        assert result["passed"] is True
        assert result["details"]["user_id"]["null_count"] == 0
        assert result["details"]["email"]["null_count"] == 0
    
    def test_required_fields_validation_with_nulls(self, spark_session):
        """Test required fields validation when some fields have nulls"""
        schema = StructType([
            StructField("user_id", StringType(), True),
            StructField("email", StringType(), True),
            StructField("phone", StringType(), True)
        ])
        
        data = [
            ("user_1", "john@example.com", "555-1234"),
            ("user_2", None, "555-5678"),  
            ("user_3", "bob@example.com", None),  
            ("user_4", "alice@example.com", "555-9012")
        ]
        
        df = spark_session.createDataFrame(data, schema)
        checker = DataQualityChecker(spark_session)
        
        result = checker.check_required_fields(df, ["user_id", "email", "phone"], "users")
        
        assert result["passed"] is False 
        assert result["details"]["email"]["null_count"] == 1
        assert result["details"]["phone"]["null_count"] == 1
        assert result["details"]["user_id"]["null_count"] == 0  
    
    def test_unique_fields_validation_success(self, spark_session):
        """Test unique fields validation when all values are unique"""
        schema = StructType([
            StructField("user_id", StringType(), True),
            StructField("email", StringType(), True),
            StructField("name", StringType(), True)
        ])
        
        data = [
            ("user_1", "john@example.com", "John Smith"),
            ("user_2", "jane@example.com", "Jane Doe"),
            ("user_3", "bob@example.com", "Bob Johnson")
        ]
        
        df = spark_session.createDataFrame(data, schema)
        checker = DataQualityChecker(spark_session)
        
        result = checker.check_unique_fields(df, ["user_id", "email"], "users")
        
        assert result["passed"] is True
        assert result["details"]["user_id"]["duplicate_count"] == 0
        assert result["details"]["email"]["duplicate_count"] == 0
    
    def test_unique_fields_validation_with_duplicates(self, spark_session):
        """Test unique fields validation when duplicates exist"""
        schema = StructType([
            StructField("user_id", StringType(), True),
            StructField("email", StringType(), True)
        ])
        
        data = [
            ("user_1", "john@example.com"),
            ("user_1", "john.alt@example.com"), 
            ("user_2", "jane@example.com"),
            ("user_3", "bob@example.com"),
            ("user_3", "bob2@example.com")  
        ]
        
        df = spark_session.createDataFrame(data, schema)
        checker = DataQualityChecker(spark_session)
        
        result = checker.check_unique_fields(df, ["user_id"], "users")
        
        assert result["passed"] is False
        assert result["details"]["user_id"]["duplicate_count"] == 2  
    
    def test_business_rules_validation_success(self, spark_session):
        """Test business rules validation when all rules pass"""
        schema = StructType([
            StructField("order_id", StringType(), True),
            StructField("order_amount", DoubleType(), True),
            StructField("discount_amount", DoubleType(), True),
            StructField("created_at", DateType(), True)
        ])
        
        today = date.today()
        data = [
            ("order_1", 25.99, 2.50, today),
            ("order_2", 50.00, 0.00, today),
            ("order_3", 75.25, 5.25, today),
            ("order_4", 100.00, 10.00, today)
        ]
        
        df = spark_session.createDataFrame(data, schema)
        checker = DataQualityChecker(spark_session)
        
        rules = [
            "order_amount >= 0",
            "discount_amount >= 0",
            "discount_amount <= order_amount"
        ]
        
        result = checker.check_business_rules(df, rules, "orders")
        
        assert result["passed"] is True
        for rule in rules:
            assert result["details"][rule]["violations"] == 0
    
    def test_business_rules_validation_with_violations(self, spark_session):
        """Test business rules validation when some rules fail"""
        schema = StructType([
            StructField("order_id", StringType(), True),
            ("order_amount", DoubleType()),
            ("created_at", DateType())
        ])
        
      
        schema = StructType([
            StructField("order_id", StringType(), True),
            StructField("order_amount", DoubleType(), True),
            StructField("created_at", DateType(), True)
        ])
        
        today = date.today()
        data = [
            ("order_1", 25.99, today),
            ("order_2", -10.50, today),  
            ("order_3", 50.00, today),
            ("order_4", 100.00, today)
        ]
        
        df = spark_session.createDataFrame(data, schema)
        checker = DataQualityChecker(spark_session)
        
        result = checker.check_business_rules(df, ["order_amount >= 0"], "orders")
        
        assert result["passed"] is False
        assert result["details"]["order_amount >= 0"]["violations"] == 1
        assert result["details"]["order_amount >= 0"]["violation_percentage"] == 25.0  # 1 out of 4 = 25%
    
    def test_data_profile_generation(self, spark_session):
        """Test data profile generation"""
        schema = StructType([
            StructField("user_id", StringType(), True),
            StructField("age", IntegerType(), True),
            StructField("salary", DoubleType(), True),
            StructField("created_at", TimestampType(), True)
        ])
        
        data = [
            ("user_1", 25, 50000.00, datetime(2023, 1, 1)),
            ("user_2", 30, 60000.00, datetime(2023, 1, 2)),
            ("user_3", 35, 75000.00, datetime(2023, 1, 3)),
            ("user_4", 28, None, datetime(2023, 1, 4)),
            ("user_5", 32, 68000.00, datetime(2023, 1, 5))
        ]
        
        df = spark_session.createDataFrame(data, schema)
        checker = DataQualityChecker(spark_session)
        
        profile = checker.generate_data_profile(df, "users")
        
        assert profile["table_name"] == "users"
        assert profile["row_count"] == 5
        assert profile["column_count"] == 4
        
      
        user_id_profile = profile["columns"]["user_id"]
        assert user_id_profile["data_type"] == "string"
        assert user_id_profile["null_count"] == 0
        assert user_id_profile["distinct_count"] == 5  
        
        age_profile = profile["columns"]["age"]
        assert age_profile["data_type"] in ["int", "integer"]
        assert "min" in age_profile
        assert "max" in age_profile
        assert "mean" in age_profile
        
      
        salary_profile = profile["columns"]["salary"]
        assert salary_profile["null_count"] == 1

class TestConfigManagement:
    """Test suite for configuration management"""
    
    def test_config_loading_default_path(self, temp_config_file):
        """Test loading configuration from default path"""
        config_manager = ConfigManager(temp_config_file)
        
        assert config_manager.config is not None
        assert config_manager.config["environment"] == "test"
        assert config_manager.get_environment() == "test"
    
    def test_config_s3_retrieval(self, temp_config_file):
        """Test S3 configuration retrieval"""
        config_manager = ConfigManager(temp_config_file)
        
        s3_config = config_manager.get_s3_config()
        
        assert isinstance(s3_config, dict)
        assert "bronze_bucket" in s3_config
        assert "silver_bucket" in s3_config
        assert "gold_bucket" in s3_config
    
    def test_database_config_retrieval(self, temp_config_file):
        """Test database configuration retrieval"""
        config_manager = ConfigManager(temp_config_file)
        
       
        rds_config = config_manager.get_database_config("source_rds")
        assert rds_config["host"] == "test-db.example.com"
        assert rds_config["port"] == 3306
        assert rds_config["database"] == "mercari_test"
        
        
        sql_config = config_manager.get_database_config("sql_server_dw")
        assert sql_config["host"] == "test-dw.example.com"
        assert sql_config["port"] == 1433
        assert sql_config["database"] == "MercariTestDW"
    
    def test_jdbc_url_generation(self, temp_config_file):
        """Test JDBC URL generation"""
        config_manager = ConfigManager(temp_config_file)
       
        rds_url = config_manager.get_rds_jdbc_url()
        assert "jdbc:mysql://" in rds_url
        assert "test-db.example.com:3306" in rds_url
        assert "mercari_test" in rds_url
        
        
        sql_url = config_manager.get_sql_server_jdbc_url()
        assert "jdbc:sqlserver://" in sql_url
        assert "test-dw.example.com:1433" in sql_url
        assert "MercariTestDW" in sql_url
    
    def test_data_quality_rules_retrieval(self, temp_config_file):
        """Test data quality rules retrieval"""
        config_manager = ConfigManager(temp_config_file)
        
     
        users_rules = config_manager.get_data_quality_rules("users")
        assert "required_fields" in users_rules
        assert "unique_fields" in users_rules
        assert "user_id" in users_rules["required_fields"]
        
    
        orders_rules = config_manager.get_data_quality_rules("orders")
        assert "required_fields" in orders_rules
        assert "business_rules" in orders_rules
        assert "order_amount >= 0" in orders_rules["business_rules"]
    
    def test_environment_validation(self, temp_config_file):
        """Test environment validation methods"""
        config_manager = ConfigManager(temp_config_file)
        
        assert config_manager.get_environment() == "test"
        assert config_manager.is_development() is False
        assert config_manager.is_production() is False
        assert config_manager.is_staging() is False
    
    def test_bucket_name_retrieval(self, temp_config_file):
        """Test bucket name retrieval by type"""
        config_manager = ConfigManager(temp_config_file)
        
        bronze_bucket = config_manager.get_bucket_name("bronze")
        silver_bucket = config_manager.get_bucket_name("silver")
        gold_bucket = config_manager.get_bucket_name("gold")
        
        assert bronze_bucket == "s3://test-bronze"
        assert silver_bucket == "s3://test-silver"
        assert gold_bucket == "s3://test-gold"
    
    def test_invalid_database_config(self, temp_config_file):
        """Test error handling for invalid database configuration"""
        config_manager = ConfigManager(temp_config_file)
        
        with pytest.raises(ValueError, match="Database configuration 'nonexistent' not found"):
            config_manager.get_database_config("nonexistent")
    
    def test_config_summary(self, temp_config_file):
        """Test configuration summary generation"""
        config_manager = ConfigManager(temp_config_file)
        
        summary = config_manager.get_config_summary()
        
        assert "environment" in summary
        assert "s3_buckets" in summary
        assert "databases" in summary
        assert summary["environment"] == "test"
        assert "bronze_bucket" in summary["s3_buckets"]

class TestPipelineIntegration:
    """Integration tests for pipeline components"""
    
    def test_end_to_end_data_flow_simulation(self, spark_session):
        """Test simulation of end-to-end data flow"""
       
        bronze_schema = StructType([
            StructField("user_id", StringType(), True),
            StructField("email", StringType(), True),
            StructField("state", StringType(), True),
            StructField("signup_date", DateType(), True),
            StructField("created_at", TimestampType(), True)
        ])
        
        bronze_data = [
            ("user_001", "john.doe@email.com", "CA", date(2023, 1, 15), datetime(2023, 1, 15, 10, 30)),
            ("user_002", "jane.smith@email.com", "NY", date(2023, 2, 20), datetime(2023, 2, 20, 14, 15)),
            ("user_003", "bob.johnson@email.com", "TX", date(2023, 3, 10), datetime(2023, 3, 10, 9, 45)),
            ("user_004", "alice.brown@email.com", "FL", date(2023, 4, 5), datetime(2023, 4, 5, 16, 20)),
            ("user_005", "charlie.wilson@email.com", "CA", date(2023, 5, 12), datetime(2023, 5, 12, 11, 0))
        ]
        
        bronze_df = spark_session.createDataFrame(bronze_data, bronze_schema)
        
       
        from pyspark.sql.functions import upper, trim, length, year, month
        
       
        silver_df = bronze_df \
            .withColumn("email_clean", trim(bronze_df.email)) \
            .withColumn("state_upper", upper(trim(bronze_df.state))) \
            .withColumn("email_length", length(bronze_df.email)) \
            .withColumn("signup_year", year(bronze_df.signup_date)) \
            .withColumn("signup_month", month(bronze_df.signup_date)) \
            .filter(bronze_df.email.isNotNull()) 
   
        assert silver_df.count() == 5 
        
       
        emails = [row.email_clean for row in silver_df.select("email_clean").collect()]
        assert all(email.endswith("@email.com") for email in emails)
        
    
        states = [row.state_upper for row in silver_df.select("state_upper").collect()]
        assert all(state.isupper() for state in states)
        

        assert "email_length" in silver_df.columns
        assert "signup_year" in silver_df.columns
        assert "signup_month" in silver_df.columns
        
 
        checker = DataQualityChecker(spark_session)
        email_validation = checker.check_required_fields(silver_df, ["email_clean"], "users_silver")
        assert email_validation["passed"] is True
        
        unique_check = checker.check_unique_fields(silver_df, ["user_id"], "users_silver")
        assert unique_check["passed"] is True  
    
    def test_data_quality_check_integration(self, spark_session):
        """Test integration between data quality checks and data processing"""

        schema = StructType([
            StructField("order_id", StringType(), True),
            StructField("user_id", StringType(), True),
            StructField("amount", DoubleType(), True),
            StructField("order_date", DateType(), True)
        ])
        
        data = [
            ("order_001", "user_001", 25.99, date(2023, 6, 1)),
            ("order_002", "user_002", -5.00, date(2023, 6, 2)),
            ("order_003", "user_001", 30.50, date(2023, 6, 3)),  
            ("order_004", "user_003", 75.00, date(2023, 6, 4)),
            ("order_005", None, 100.00, date(2023, 6, 5))
        ]
        
        df = spark_session.createDataFrame(data, schema)
        checker = DataQualityChecker(spark_session)
       
        quality_rules = {
            "required_fields": ["order_id", "user_id", "amount"],
            "unique_fields": ["order_id"],
            "business_rules": ["amount >= 0"]
        }
        
        result = checker.run_full_quality_check(df, "orders", quality_rules)
     
        assert result["overall_passed"] is False
        assert len(result["checks"]) == 3  
        
      
        req_fields_check = next(check for check in result["checks"] if check["check_type"] == "required_fields")
        assert req_fields_check["passed"] is False
        assert req_fields_check["details"]["user_id"]["null_count"] == 1
        
       
        unique_check = next(check for check in result["checks"] if check["check_type"] == "unique_fields")
        assert unique_check["passed"] is True  
        
     
        business_rules_check = next(check for check in result["checks"] if check["check_type"] == "business_rules")
        assert business_rules_check["passed"] is False
        assert business_rules_check["details"]["amount >= 0"]["violations"] == 1
    
    def test_mixed_data_types_handling(self, spark_session):
        """Test handling of various data types in quality checks"""
        schema = StructType([
            StructField("id", StringType(), True),
            StructField("text_field", StringType(), True),
            StructField("int_field", IntegerType(), True),
            StructField("float_field", DoubleType(), True),
            StructField("date_field", DateType(), True),
            StructField("timestamp_field", TimestampType(), True)
        ])
        
        data = [
            ("1", "hello", 42, 3.14, date(2023, 1, 1), datetime(2023, 1, 1, 12, 0)),
            ("2", None, 100, 2.71, date(2023, 2, 1), datetime(2023, 2, 1, 14, 30)),
            ("3", "world", None, None, None, None),
            ("4", "test", 0, 0.0, date(2023, 4, 1), datetime(2023, 4, 1, 16, 45))
        ]
        
        df = spark_session.createDataFrame(data, schema)
        checker = DataQualityChecker(spark_session)

        result = checker.check_required_fields(df, ["id", "text_field", "int_field", "float_field"], "mixed_types")
        
        assert result["passed"] is False 
        assert result["details"]["id"]["null_count"] == 0
        assert result["details"]["text_field"]["null_count"] == 1
        assert result["details"]["int_field"]["null_count"] == 1
        assert result["details"]["float_field"]["null_count"] == 1
        
 
        profile = checker.generate_data_profile(df, "mixed_types")
        
        assert profile["row_count"] == 4
        assert profile["column_count"] == 6
    
        for col_name, col_profile in profile["columns"].items():
            assert "data_type" in col_profile
            assert "null_count" in col_profile
            assert "distinct_count" in col_profile

class TestErrorHandling:
    """Test suite for error handling scenarios"""
    
    def test_missing_table_error_handling(self, spark_session):
        """Test error handling when table doesn't exist"""
        checker = DataQualityChecker(spark_session)
        
     
        schema = StructType([StructField("test_col", StringType(), True)])
        empty_df = spark_session.createDataFrame([], schema)
    
        result = checker.check_required_fields(empty_df, ["non_existent_field"], "test_table")
        
        assert result["passed"] is False
        assert "non_existent_field" in result["details"]
        assert "error" in result["details"]["non_existent_field"]
    
    def test_invalid_business_rule_handling(self, spark_session):
        """Test handling of invalid business rules"""
        schema = StructType([
            StructField("value", DoubleType(), True)
        ])
        
        data = [("test", 1.0)]
        df = spark_session.createDataFrame(data, schema)
        checker = DataQualityChecker(spark_session)
    
        result = checker.check_business_rules(df, ["invalid_rule syntax here"], "test_table")
        
        assert result["passed"] is False
        assert "invalid_rule syntax here" in result["details"]
        assert "error" in result["details"]["invalid_rule syntax here"]

if __name__ == "__main__":

    pytest.main([
        __file__, 
        "-v",
        "--tb=short",
        "--strict-markers",
        "--disable-warnings"
    ])
