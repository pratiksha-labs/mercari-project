"""
Gold Layer - Dimensional Model Builder
Builds dimensional model and fact tables for analytics

This module creates the business-ready dimensional model including fact and dimension
tables for the data warehouse. It processes data from Silver layer and loads into
SQL Server for BI consumption.

Author: Data Engineering Team
Copyright (c) 2025 - All Rights Reserved
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, lit, to_date, year, month, dayofmonth, 
    current_timestamp, when, coalesce, round
)
import logging
from typing import Dict, Any, Optional
import json

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class DimensionalModelBuilder:
    """Builds dimensional model for analytics and BI consumption"""
    
    def __init__(self, spark_session: Optional[SparkSession] = None):
        self.spark = spark_session if spark_session else SparkSession.builder.getOrCreate()
        self.stats = {'dimensions_built': 0, 'facts_built': 0, 'errors': []}
    
    def build_date_dimension(self, start_year: int = 2020, end_year: int = 2025) -> DataFrame:
        """Build date dimension table"""
        try:
            logger.info(f"Building date dimension from {start_year} to {end_year}")
            
      
            date_range = self.spark.range(0, 365 * (end_year - start_year + 1)) \
                                 .selectExpr("id + timestamp('2020-01-01') as date_key")
            
            date_dim = date_range.select(
                col("date_key").alias("date_key"),
                to_date(col("date_key")).alias("full_date"),
                year(col("date_key")).alias("year"),
                month(col("date_key")).alias("month"),
                dayofmonth(col("date_key")).alias("day"),
                when(dayofmonth(col("date_key")) <= 15, 1).otherwise(0).alias("is_first_half_month"),
                when((col("date_key").cast("date").between("2020-06-01", "2020-08-31")) |
                     (col("date_key").cast("date").between("2021-06-01", "2021-08-31")) |
                     (col("date_key").cast("date").between("2022-06-01", "2022-08-31")) |
                     (col("date_key").cast("date").between("2023-06-01", "2023-08-31")) |
                     (col("date_key").cast("date").between("2024-06-01", "2024-08-31")) |
                     (col("date_key").cast("date").between("2025-06-01", "2025-08-31")), 1).otherwise(0).alias("is_summer")
            )
            
            self.stats['dimensions_built'] += 1
            logger.info(f"Date dimension built successfully. Rows: {date_dim.count():,}")
            return date_dim
            
        except Exception as e:
            logger.error(f"Error building date dimension: {str(e)}")
            raise
    
    def build_user_dimension(self, config: Dict[str, Any]) -> DataFrame:
        """Build user dimension from Silver layer data"""
        try:
            logger.info("Building user dimension...")
    
            silver_path = f"{config['s3']['silver_bucket']}/users/"
            users_df = self.spark.read.format("delta").load(silver_path)
  
            user_dim = users_df.select(
                col("user_id").alias("user_key"),
                col("email_clean").alias("email"),
                col("first_name_clean").alias("first_name"),
                col("last_name_clean").alias("last_name"),
                col("full_name").alias("full_name"),
                col("state_clean").alias("state"),
                col("phone_clean").alias("phone"),
                col("email_valid").alias("email_is_valid"),
                col("phone_valid").alias("phone_is_valid"),
                col("data_quality_score").alias("data_quality_score"),
                col("created_at").alias("signup_date")
            )
            
            self.stats['dimensions_built'] += 1
            logger.info(f"User dimension built successfully. Rows: {user_dim.count():,}")
            return user_dim
            
        except Exception as e:
            logger.error(f"Error building user dimension: {str(e)}")
            raise
    
    def build_sales_fact_table(self, config: Dict[str, Any]) -> DataFrame:
        """Build sales fact table"""
        try:
            logger.info("Building sales fact table...")
            

            orders_path = f"{config['s3']['silver_bucket']}/orders/"
            payments_path = f"{config['s3']['silver_bucket']}/payments/"
            
            orders_df = self.spark.read.format("delta").load(orders_path)
            payments_df = self.spark.read.format("delta").load(payments_path)
            
        
            sales_df = orders_df.alias("orders").join(
                payments_df.alias("payments"),
                col("orders.order_id") == col("payments.order_id"),
                "left"
            )
            
         
            fact_sales = sales_df.select(
                col("orders.order_id").alias("order_key"),
                col("orders.user_id").alias("user_key"),
                to_date(col("orders.created_at")).alias("order_date"),
                col("orders.order_amount_clean").alias("gross_amount"),
                col("orders.discount_amount_clean").alias("discount_amount"),
                col("orders.shipping_cost_clean").alias("shipping_amount"),
                col("orders.net_amount").alias("net_amount"),
                coalesce(col("payments.payment_amount_clean"), lit(0)).alias("paid_amount"),
                col("orders.order_status_clean").alias("order_status"),
                col("payments.payment_status_clean").alias("payment_status"),
                when(col("orders.net_amount") == coalesce(col("payments.payment_amount_clean"), 0), True)
                .otherwise(False).alias("is_fully_paid"),
                col("orders.processing_timestamp").alias("created_timestamp")
            )
            
            self.stats['facts_built'] += 1
            logger.info(f"Sales fact table built successfully. Rows: {fact_sales.count():,}")
            return fact_sales
            
        except Exception as e:
            logger.error(f"Error building sales fact table: {str(e)}")
            raise
    
    def write_to_sql_server(self, df: DataFrame, table_name: str, config: Dict[str, Any]) -> bool:
        """Write DataFrame to SQL Server data warehouse"""
        try:
            if df.rdd.isEmpty():
                logger.warning(f"No data to write for {table_name}")
                return False
            
            logger.info(f"Writing {df.count():,} records to SQL Server table: {table_name}")
            
        
            df.write \
              .format("jdbc") \
              .option("url", config["sql_server"]["url"]) \
              .option("dbtable", table_name) \
              .option("user", config["sql_server"]["user"]) \
              .option("password", config["sql_server"]["password"]) \
              .option("driver", "com.microsoft.sqlserver.jdbc.SQLServerDriver") \
              .mode("overwrite") \
              .save()
            
            logger.info(f"Successfully wrote {table_name} to SQL Server")
            return True
            
        except Exception as e:
            logger.error(f"Error writing {table_name} to SQL Server: {str(e)}")
            return False
    
    def write_to_gold_s3(self, df: DataFrame, s3_path: str) -> bool:
        """Write DataFrame to Gold layer S3"""
        try:
            if df.rdd.isEmpty():
                logger.warning("No data to write to Gold layer")
                return False
            
            logger.info(f"Writing {df.count():,} records to Gold layer: {s3_path}")
            
            df.write.format("delta").mode("overwrite").option("mergeSchema", "true").save(s3_path)
            
            logger.info("Successfully wrote to Gold layer")
            return True
            
        except Exception as e:
            logger.error(f"Error writing to Gold layer: {str(e)}")
            return False
    
    def build_all_dimensions_and_facts(self, config: Dict[str, Any]) -> bool:
        """Build all dimensions and fact tables"""
        try:
            logger.info("Starting dimensional model build...")
            
           
            date_dim = self.build_date_dimension()
            user_dim = self.build_user_dimension(config)
            
       
            sales_fact = self.build_sales_fact_table(config)
            

            logger.info("Writing dimensions and facts to Gold layer S3...")
            gold_bucket = config["s3"]["gold_bucket"]
            
            self.write_to_gold_s3(date_dim, f"{gold_bucket}/dimensions/date/")
            self.write_to_gold_s3(user_dim, f"{gold_bucket}/dimensions/user/")
            self.write_to_gold_s3(sales_fact, f"{gold_bucket}/facts/sales/")
      
            logger.info("Writing dimensions and facts to SQL Server...")
            
            sql_success = True
            try:
                self.write_to_sql_server(date_dim, "DimDate", config)
                self.write_to_sql_server(user_dim, "DimUser", config)
                self.write_to_sql_server(sales_fact, "FactSales", config)
            except Exception as e:
                logger.error(f"SQL Server write failed: {str(e)}")
                sql_success = False
            
            logger.info(f"Dimensional model build completed!")
            logger.info(f"Dimensions built: {self.stats['dimensions_built']}")
            logger.info(f"Facts built: {self.stats['facts_built']}")
            
            return sql_success
            
        except Exception as e:
            logger.error(f"Failed to build dimensional model: {str(e)}")
            self.stats['errors'].append(str(e))
            return False

def main():
    """Main execution function"""
    config = {
        "s3": {
            "silver_bucket": "s3://mercari-us-datalake/silver",
            "gold_bucket": "s3://mercari-us-datalake/gold"
        },
        "sql_server": {
            "url": "jdbc:sqlserver://mercari-us-dw.database.windows.net:1433;database=MercariDW",
            "user": "mercari_user",
            "password": "secure_password"
        }
    }
    
    builder = DimensionalModelBuilder()
    success = builder.build_all_dimensions_and_facts(config)
    
    if success:
        logger.info("Dimensional model build completed successfully")
    else:
        logger.error("Dimensional model build failed")
        raise Exception("Build failed")

if __name__ == "__main__":
    main()
