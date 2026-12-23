"""
DuckDB query engine for FlashDuck
"""

from dataclasses import replace
from datetime import datetime
import logging
from pathlib import Path
from typing import Any, Dict
import duckdb
import pandas as pd
from .cache import CacheManager
from .config import Config
from .utils import validate_sql_readonly, dataframe_to_arrow_ipc, quote_identifier


class QueryEngine:
    """Executes SQL queries using DuckDB on cached data"""
    
    def __init__(self, config: Config, cache_manager: CacheManager):
        self.config = config
        self.cache_manager = cache_manager
        self.logger = logging.getLogger(__name__)
        # Queries run on cursors of the cache, which has external access off.
    
    def execute_sql(self, sql: str) -> Dict[str, Any]:
        """Execute SQL query and return results"""

        start_time = datetime.now()
        try:
            # Validate SQL is read-only
            validate_sql_readonly(sql)
            validate_time = datetime.now() - start_time
            available_tables = self.cache_manager.get_table_names()
            if not available_tables:
                return {
                    "success": False,
                    "error": "No tables available in cache",
                    "rows": 0,
                    "columns": [],
                    "data": []
                }

            # Execute query using the shared DuckDB connection
            result = self.cache_manager.cursor().execute(sql).fetchdf()
            run_time = datetime.now() - start_time

            # Format output based on configuration
            if self.config.sql_output_format == "json":
                data = result.to_dict('records')
            elif self.config.sql_output_format == "csv":
                data = result.to_csv(index=False)
            elif self.config.sql_output_format == "arrow":
                data = dataframe_to_arrow_ipc(result).hex()  # Hex encode for JSON serialization
            else:
                data = result.to_dict('records')  # Default to JSON

            final_time = datetime.now() - start_time

            self.logger.debug(f"SQL times - validate: {validate_time}, run: {run_time}, finalize: {final_time}")

            return {
                "success": True,
                "rows": len(result),
                "columns": list(result.columns),
                "data": data,
                "sql": sql,
                "format": self.config.sql_output_format,
                "available_tables": available_tables
            }
                
        except Exception as e:
            self.logger.error(f"SQL execution failed: {e}")
            return {
                "success": False,
                "error": str(e),
                "rows": 0,
                "columns": [],
                "data": [],
                "sql": sql
            }
    
    def execute_sql_direct_parquet(self, sql: str, db_root: str) -> Dict[str, Any]:
        """Execute SQL against a fresh load of the files in ``db_root``."""
        from .file_monitor import FileMonitor

        start = datetime.now()

        def failure(error: str) -> Dict[str, Any]:
            return {
                "success": False,
                "error": error,
                "rows": 0,
                "columns": [],
                "data": [],
                "sql": sql,
                "source": "direct_parquet",
            }

        if not Path(db_root).is_dir():
            return failure(f"Database directory does not exist: {db_root}")
        config = replace(self.config, db_root=db_root, file_format="parquet")
        try:
            cache = CacheManager(config)
            try:
                if not FileMonitor(config, cache).load_and_cache_data():
                    return failure("Some data files could not be read")
                result = QueryEngine(config, cache).execute_sql(sql)
            finally:
                cache.close()
        except Exception as e:
            self.logger.error(f"Direct query failed: {e}")
            return failure(str(e))
        result["source"] = "direct_parquet"
        result["query_time"] = (datetime.now() - start).total_seconds()
        return result

    def get_table_info(self) -> Dict[str, Any]:
        """Get information about all cached tables"""
        try:
            # Get info for all tables
            all_table_info = self.cache_manager.get_all_table_info()
            table_names = self.cache_manager.get_table_names()
            
            if not table_names:
                return {
                    "exists": False,
                    "tables": {},
                    "total_tables": 0,
                    "total_rows": 0,
                    "total_size_bytes": 0
                }
            
            total_rows = sum(info.get("rows", 0) for info in all_table_info.values())
            total_size = sum(info.get("size_bytes", 0) for info in all_table_info.values())
            
            return {
                "exists": True,
                "tables": all_table_info,
                "total_tables": len(table_names),
                "total_rows": total_rows,
                "total_size_bytes": total_size,
                "table_names": table_names
            }
            
        except Exception as e:
            self.logger.error(f"Failed to get table info: {e}")
            return {
                "exists": False,
                "error": str(e)
            }
    
    def get_sample_data(self, limit: int = 10, table_name: str = None) -> Dict[str, Any]:
        """Get sample data from tables"""
        if table_name:
            sql = f"SELECT * FROM {quote_identifier(table_name)} LIMIT {int(limit)}"
        else:
            # Get sample from all tables
            table_names = self.cache_manager.get_table_names()
            if not table_names:
                return {
                    "success": False,
                    "error": "No tables available",
                    "rows": 0,
                    "columns": [],
                    "data": []
                }
            
            # For "All Tables" view, just show first table with table info
            # UNION ALL would fail due to different schemas across tables
            first_table = table_names[0]
            sql = f"SELECT '{first_table}' as _table_name, * FROM {quote_identifier(first_table)} LIMIT {int(limit)}"
        
        return self.execute_sql(sql)
    
    def get_column_stats(self, column: str) -> Dict[str, Any]:
        """Get statistics for a specific column"""
        sql = f"""
        SELECT 
            COUNT(*) as total_count,
            COUNT({column}) as non_null_count,
            COUNT(DISTINCT {column}) as unique_count
        FROM {self.config.table_name}
        """
        
        result = self.execute_sql(sql)
        if not result["success"]:
            return result
        
        # Add type information
        try:
            df = self.cache_manager.load_snapshot()
            if df is not None and column in df.columns:
                result["data"][0]["data_type"] = str(df[column].dtype)
        except Exception as e:
            self.logger.warning(f"Failed to get column type: {e}")
        
        return result
    
    def validate_query(self, sql: str) -> Dict[str, Any]:
        """Validate SQL query without executing it"""
        try:
            validate_sql_readonly(sql)
            
            # Try to parse the query with DuckDB
            df = self.cache_manager.load_snapshot()
            if df is None:
                return {
                    "valid": False,
                    "error": "No data available for validation"
                }
            
            conn = duckdb.connect()

            try:
                conn.register(self.config.table_name, df)
                # Try to explain the query (doesn't execute it)
                conn.execute(f"EXPLAIN {sql}")
                return {"valid": True}
            finally:
                conn.close()
                
        except Exception as e:
            return {
                "valid": False,
                "error": str(e)
            }
