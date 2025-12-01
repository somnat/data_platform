"""
Database Connector

Connector for reading data from SQL databases (PostgreSQL, MySQL, SQL Server, etc.)
Supports both full loads and incremental loads with watermarking.
"""

from typing import Any, Dict, Iterator, List, Optional
from datetime import datetime
import logging

from sqlalchemy import create_engine, text, MetaData, Table
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError

from .base_connector import BaseConnector, ConnectorStatus

logger = logging.getLogger(__name__)


class DatabaseConnector(BaseConnector):
    """
    Connector for SQL databases.
    
    Supports:
    - PostgreSQL, MySQL, SQL Server, Oracle, SQLite
    - Full table reads
    - Custom SQL queries
    - Incremental loads with watermarking
    - Batch processing
    """
    
    def __init__(
        self,
        name: str,
        connection_string: str,
        query: Optional[str] = None,
        table: Optional[str] = None,
        incremental_column: Optional[str] = None,
        incremental_value: Optional[Any] = None,
        **kwargs
    ):
        """
        Initialize database connector.
        
        Args:
            name: Connector name
            connection_string: SQLAlchemy connection string
            query: SQL query to execute (optional)
            table: Table name to read from (optional, used if query not provided)
            incremental_column: Column to use for incremental loads
            incremental_value: Last value for incremental loads
            **kwargs: Additional configuration
        """
        config = {
            "connection_string": connection_string,
            "query": query,
            "table": table,
            "incremental_column": incremental_column,
            "incremental_value": incremental_value,
            **kwargs
        }
        super().__init__(name, config)
        
        self.connection_string = connection_string
        self.query = query
        self.table = table
        self.incremental_column = incremental_column
        self.incremental_value = incremental_value
        self.engine: Optional[Engine] = None
        self.metadata: Optional[MetaData] = None
    
    def connect(self) -> bool:
        """
        Establish database connection.
        
        Returns:
            True if connection successful
        """
        try:
            self.logger.info(f"Connecting to database: {self.name}")
            self.status = ConnectorStatus.CONNECTING
            
            self.engine = create_engine(
                self.connection_string,
                pool_pre_ping=True,
                pool_size=self.config.get("pool_size", 5),
                max_overflow=self.config.get("max_overflow", 10),
                echo=self.config.get("echo", False)
            )
            
            # Test connection
            with self.engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            
            self.metadata = MetaData()
            self.status = ConnectorStatus.CONNECTED
            self.logger.info(f"Successfully connected to database: {self.name}")
            return True
            
        except SQLAlchemyError as e:
            self.logger.error(f"Failed to connect to database {self.name}: {str(e)}")
            self.status = ConnectorStatus.ERROR
            return False
    
    def disconnect(self) -> bool:
        """
        Close database connection.
        
        Returns:
            True if disconnection successful
        """
        try:
            if self.engine:
                self.engine.dispose()
                self.engine = None
                self.metadata = None
            
            self.status = ConnectorStatus.DISCONNECTED
            self.logger.info(f"Disconnected from database: {self.name}")
            return True
            
        except Exception as e:
            self.logger.error(f"Error disconnecting from database {self.name}: {str(e)}")
            return False
    
    def test_connection(self) -> bool:
        """
        Test database connection.
        
        Returns:
            True if connection is valid
        """
        try:
            if not self.engine:
                return False
            
            with self.engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            
            return True
            
        except SQLAlchemyError as e:
            self.logger.error(f"Connection test failed for {self.name}: {str(e)}")
            return False
    
    def read(self, batch_size: int = 1000, **kwargs) -> Iterator[List[Dict[str, Any]]]:
        """
        Read data from database in batches.
        
        Args:
            batch_size: Number of records per batch
            **kwargs: Additional parameters
        
        Yields:
            Batches of records as list of dictionaries
        """
        if not self.engine:
            raise RuntimeError("Not connected to database. Call connect() first.")
        
        self.metrics.start()
        
        try:
            # Build query
            query = self._build_query()
            
            self.logger.info(f"Executing query for {self.name}")
            
            with self.engine.connect() as conn:
                result = conn.execution_options(stream_results=True).execute(text(query))
                
                batch = []
                for row in result:
                    # Convert row to dictionary
                    record = dict(row._mapping)
                    batch.append(record)
                    self.metrics.records_read += 1
                    
                    if len(batch) >= batch_size:
                        yield batch
                        batch = []
                
                # Yield remaining records
                if batch:
                    yield batch
            
            self.metrics.end()
            self.logger.info(
                f"Completed reading from {self.name}. "
                f"Records: {self.metrics.records_read}, "
                f"Duration: {self.metrics.duration():.2f}s"
            )
            
        except SQLAlchemyError as e:
            self.metrics.errors += 1
            self.metrics.end()
            self.logger.error(f"Error reading from database {self.name}: {str(e)}")
            raise
    
    def _build_query(self) -> str:
        """
        Build SQL query based on configuration.
        
        Returns:
            SQL query string
        """
        if self.query:
            # Use provided query
            query = self.query
        elif self.table:
            # Build query from table name
            query = f"SELECT * FROM {self.table}"
        else:
            raise ValueError("Either 'query' or 'table' must be provided")
        
        # Add incremental loading condition if configured
        if self.incremental_column and self.incremental_value is not None:
            # Add WHERE clause for incremental load
            if "WHERE" in query.upper():
                query += f" AND {self.incremental_column} > '{self.incremental_value}'"
            else:
                query += f" WHERE {self.incremental_column} > '{self.incremental_value}'"
        
        return query
    
    def get_schema(self) -> Dict[str, Any]:
        """
        Get schema information from the database.
        
        Returns:
            Dictionary containing schema information
        """
        if not self.engine or not self.table:
            return {}
        
        try:
            # Reflect table schema
            table_obj = Table(self.table, self.metadata, autoload_with=self.engine)
            
            columns = []
            for column in table_obj.columns:
                columns.append({
                    "name": column.name,
                    "type": str(column.type),
                    "nullable": column.nullable,
                    "primary_key": column.primary_key,
                    "autoincrement": column.autoincrement,
                })
            
            return {
                "table": self.table,
                "columns": columns,
                "primary_keys": [col.name for col in table_obj.primary_key.columns],
            }
            
        except SQLAlchemyError as e:
            self.logger.error(f"Error getting schema for {self.name}: {str(e)}")
            return {}
    
    def get_row_count(self) -> Optional[int]:
        """
        Get total row count for the query/table.
        
        Returns:
            Number of rows or None if error
        """
        if not self.engine:
            return None
        
        try:
            query = self._build_query()
            count_query = f"SELECT COUNT(*) as count FROM ({query}) as subquery"
            
            with self.engine.connect() as conn:
                result = conn.execute(text(count_query))
                row = result.fetchone()
                return row[0] if row else None
                
        except SQLAlchemyError as e:
            self.logger.error(f"Error getting row count for {self.name}: {str(e)}")
            return None
