"""
DataFlow Database Connectors

Database source and sink implementations for PostgreSQL, MySQL, and other SQL databases.
Supports connection pooling, transactions, and optimized bulk operations.
"""

import time
from typing import Dict, Any, Optional, List, Iterator
from dataclasses import dataclass
from urllib.parse import urlparse
import logging

try:
    import psycopg2
    import psycopg2.extras
    from psycopg2 import sql
    PSYCOPG2_AVAILABLE = True
except ImportError:
    PSYCOPG2_AVAILABLE = False

try:
    import pymysql
    PYMYSQL_AVAILABLE = True
except ImportError:
    PYMYSQL_AVAILABLE = False

from dataflow.connectors.base import Source, Sink, ConnectionConfig, BatchSource, BatchSink
from dataflow.core.context import ExecutionContext


@dataclass
class DatabaseConfig(ConnectionConfig):
    """Configuration for database connectors."""
    host: str = "localhost"
    port: int = 5432
    database: str = ""
    table: Optional[str] = None
    query: Optional[str] = None
    
    # Performance settings
    fetch_size: int = 1000
    connection_pool_size: int = 5
    connection_pool_overflow: int = 10
    
    # Incremental loading
    incremental_column: Optional[str] = None
    incremental_strategy: str = "timestamp"  # timestamp, auto_increment, custom
    
    # Write settings
    write_mode: str = "append"  # append, overwrite, merge
    upsert_key: Optional[List[str]] = None
    create_table: bool = True
    
    # Schema
    schema_name: Optional[str] = None


class PostgreSQLSource(BatchSource):
    """PostgreSQL source connector with optimized batch reading."""
    
    def __init__(self, config: DatabaseConfig):
        if not PSYCOPG2_AVAILABLE:
            raise ImportError("psycopg2 is required for PostgreSQL connections")
        
        super().__init__(config, batch_size=config.fetch_size)
        self.config: DatabaseConfig = config
        self._cursor = None
        self._total_count = None
    
    def connect(self) -> None:
        """Establish PostgreSQL connection."""
        try:
            connection_params = {
                'host': self.config.host,
                'port': self.config.port,
                'database': self.config.database,
                'user': self.config.username,
                'password': self.config.password,
            }
            
            self._connection = psycopg2.connect(**connection_params)
            self._connection.autocommit = True
            self._is_connected = True
            self.logger.info(f"Connected to PostgreSQL: {self.config.host}:{self.config.port}")
            
        except psycopg2.Error as e:
            self.logger.error(f"Failed to connect to PostgreSQL: {e}")
            raise
    
    def disconnect(self) -> None:
        """Close PostgreSQL connection."""
        if self._cursor:
            self._cursor.close()
            self._cursor = None
        
        if self._connection:
            self._connection.close()
            self._connection = None
            self._is_connected = False
            self.logger.info("Disconnected from PostgreSQL")
    
    def test_connection(self) -> bool:
        """Test PostgreSQL connection."""
        try:
            with self._connection.cursor() as cursor:
                cursor.execute("SELECT 1")
                return True
        except Exception as e:
            self.logger.error(f"Connection test failed: {e}")
            return False
    
    def validate_config(self) -> List[str]:
        """Validate PostgreSQL configuration."""
        errors = []
        
        if not self.config.database:
            errors.append("Database name is required")
        
        if not self.config.table and not self.config.query:
            errors.append("Either table or query must be specified")
        
        if self.config.table and self.config.query:
            errors.append("Cannot specify both table and query")
        
        if not self.config.username:
            errors.append("Username is required")
        
        return errors
    
    def get_schema(self) -> Optional[Dict[str, Any]]:
        """Get table schema information."""
        if not self.config.table:
            return None
        
        try:
            with self._connection.cursor() as cursor:
                schema_query = """
                    SELECT column_name, data_type, is_nullable, column_default
                    FROM information_schema.columns 
                    WHERE table_name = %s AND table_schema = %s
                    ORDER BY ordinal_position
                """
                schema = self.config.schema_name or 'public'
                cursor.execute(schema_query, (self.config.table, schema))
                
                columns = []
                for row in cursor.fetchall():
                    columns.append({
                        'name': row[0],
                        'type': row[1],
                        'nullable': row[2] == 'YES',
                        'default': row[3]
                    })
                
                return {
                    'table': self.config.table,
                    'schema': schema,
                    'columns': columns
                }
        
        except Exception as e:
            self.logger.error(f"Failed to get schema: {e}")
            return None
    
    def estimate_count(self, context: ExecutionContext) -> Optional[int]:
        """Estimate number of records."""
        if self._total_count is not None:
            return self._total_count
        
        try:
            query = self._build_count_query(context)
            with self._connection.cursor() as cursor:
                cursor.execute(query)
                self._total_count = cursor.fetchone()[0]
                return self._total_count
                
        except Exception as e:
            self.logger.warning(f"Failed to estimate count: {e}")
            return None
    
    def supports_incremental(self) -> bool:
        """Check if incremental loading is supported."""
        return self.config.incremental_column is not None
    
    def get_incremental_key(self) -> Optional[str]:
        """Get incremental loading column."""
        return self.config.incremental_column
    
    def read_batch(self, offset: int, limit: int, context: ExecutionContext) -> List[Dict[str, Any]]:
        """Read batch of records from PostgreSQL."""
        if not self._cursor:
            self._cursor = self._connection.cursor(
                cursor_factory=psycopg2.extras.RealDictCursor
            )
        
        query = self._build_select_query(context, offset, limit)
        
        try:
            self._cursor.execute(query)
            rows = self._cursor.fetchall()
            
            # Convert to list of dicts
            return [dict(row) for row in rows]
            
        except Exception as e:
            context.record_error(e, "postgresql_read")
            raise
    
    def _build_select_query(self, context: ExecutionContext, offset: int, limit: int) -> str:
        """Build SELECT query with pagination."""
        if self.config.query:
            # Custom query - need to wrap it for pagination
            base_query = self.config.query.rstrip(';')
            return f"({base_query}) OFFSET {offset} LIMIT {limit}"
        
        # Table query
        table_name = self._quote_identifier(self.config.table)
        if self.config.schema_name:
            table_name = f"{self._quote_identifier(self.config.schema_name)}.{table_name}"
        
        query = f"SELECT * FROM {table_name}"
        
        # Add incremental loading conditions
        if self.supports_incremental():
            last_value = context.get_processed_offset('postgresql_incremental')
            if last_value:
                column = self._quote_identifier(self.config.incremental_column)
                query += f" WHERE {column} > '{last_value}'"
        
        query += f" ORDER BY 1 OFFSET {offset} LIMIT {limit}"
        return query
    
    def _build_count_query(self, context: ExecutionContext) -> str:
        """Build COUNT query."""
        if self.config.query:
            base_query = self.config.query.rstrip(';')
            return f"SELECT COUNT(*) FROM ({base_query}) AS subquery"
        
        table_name = self._quote_identifier(self.config.table)
        if self.config.schema_name:
            table_name = f"{self._quote_identifier(self.config.schema_name)}.{table_name}"
        
        query = f"SELECT COUNT(*) FROM {table_name}"
        
        # Add incremental loading conditions  
        if self.supports_incremental():
            last_value = context.get_processed_offset('postgresql_incremental')
            if last_value:
                column = self._quote_identifier(self.config.incremental_column)
                query += f" WHERE {column} > '{last_value}'"
        
        return query
    
    def _quote_identifier(self, identifier: str) -> str:
        """Quote SQL identifier."""
        return f'"{identifier}"'
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary representation."""
        return {
            'type': 'postgresql_source',
            'config': {
                'host': self.config.host,
                'port': self.config.port,
                'database': self.config.database,
                'table': self.config.table,
                'query': self.config.query,
                'incremental_column': self.config.incremental_column,
                'fetch_size': self.config.fetch_size,
            }
        }


class PostgreSQLSink(BatchSink):
    """PostgreSQL sink connector with optimized batch writing."""
    
    def __init__(self, config: DatabaseConfig):
        if not PSYCOPG2_AVAILABLE:
            raise ImportError("psycopg2 is required for PostgreSQL connections")
        
        super().__init__(config, batch_size=config.fetch_size)
        self.config: DatabaseConfig = config
    
    def connect(self) -> None:
        """Establish PostgreSQL connection."""
        try:
            connection_params = {
                'host': self.config.host,
                'port': self.config.port,
                'database': self.config.database,
                'user': self.config.username,
                'password': self.config.password,
            }
            
            self._connection = psycopg2.connect(**connection_params)
            self._connection.autocommit = False  # Use transactions for writes
            self._is_connected = True
            self.logger.info(f"Connected to PostgreSQL: {self.config.host}:{self.config.port}")
            
        except psycopg2.Error as e:
            self.logger.error(f"Failed to connect to PostgreSQL: {e}")
            raise
    
    def disconnect(self) -> None:
        """Close PostgreSQL connection."""
        if self._connection:
            self._connection.close()
            self._connection = None
            self._is_connected = False
            self.logger.info("Disconnected from PostgreSQL")
    
    def test_connection(self) -> bool:
        """Test PostgreSQL connection."""
        try:
            with self._connection.cursor() as cursor:
                cursor.execute("SELECT 1")
                return True
        except Exception as e:
            self.logger.error(f"Connection test failed: {e}")
            return False
    
    def validate_config(self) -> List[str]:
        """Validate PostgreSQL configuration."""
        errors = []
        
        if not self.config.database:
            errors.append("Database name is required")
        
        if not self.config.table:
            errors.append("Table name is required for sink")
        
        if not self.config.username:
            errors.append("Username is required")
        
        if self.config.write_mode not in ['append', 'overwrite', 'merge']:
            errors.append("write_mode must be 'append', 'overwrite', or 'merge'")
        
        return errors
    
    def get_schema(self) -> Optional[Dict[str, Any]]:
        """Get table schema information."""
        return None  # Implement if needed
    
    def supports_upsert(self) -> bool:
        """PostgreSQL supports upsert via ON CONFLICT."""
        return True
    
    def supports_transactions(self) -> bool:
        """PostgreSQL supports transactions."""
        return True
    
    def get_write_mode(self) -> str:
        """Get write mode."""
        return self.config.write_mode
    
    def create_table_if_not_exists(self, schema: Dict[str, Any]) -> None:
        """Create table if it doesn't exist."""
        if not self.config.create_table:
            return
        
        # Simple table creation - in real implementation would be more sophisticated
        table_name = self._quote_identifier(self.config.table)
        if self.config.schema_name:
            table_name = f"{self._quote_identifier(self.config.schema_name)}.{table_name}"
        
        try:
            with self._connection.cursor() as cursor:
                # Check if table exists
                check_query = """
                    SELECT EXISTS (
                        SELECT FROM information_schema.tables 
                        WHERE table_name = %s AND table_schema = %s
                    )
                """
                schema_name = self.config.schema_name or 'public'
                cursor.execute(check_query, (self.config.table, schema_name))
                
                if not cursor.fetchone()[0]:
                    # Table doesn't exist, create it
                    # This is a simplified version - real implementation would infer schema
                    create_query = f"""
                        CREATE TABLE {table_name} (
                            id SERIAL PRIMARY KEY,
                            data JSONB,
                            created_at TIMESTAMP DEFAULT NOW()
                        )
                    """
                    cursor.execute(create_query)
                    self._connection.commit()
                    self.logger.info(f"Created table {table_name}")
                
        except Exception as e:
            self.logger.error(f"Failed to create table: {e}")
            self._connection.rollback()
            raise
    
    def write_batch(self, records: List[Dict[str, Any]], context: ExecutionContext) -> int:
        """Write batch of records to PostgreSQL."""
        if not records:
            return 0
        
        table_name = self._quote_identifier(self.config.table)
        if self.config.schema_name:
            table_name = f"{self._quote_identifier(self.config.schema_name)}.{table_name}"
        
        try:
            with self._connection.cursor() as cursor:
                if self.config.write_mode == 'overwrite' and context.metrics.records_written == 0:
                    # Truncate table on first batch for overwrite mode
                    cursor.execute(f"TRUNCATE TABLE {table_name}")
                
                # Get column names from first record
                if records:
                    columns = list(records[0].keys())
                    column_names = ', '.join(self._quote_identifier(col) for col in columns)
                    placeholders = ', '.join(['%s'] * len(columns))
                    
                    if self.config.write_mode == 'merge' and self.config.upsert_key:
                        # Use ON CONFLICT for upsert
                        conflict_columns = ', '.join(
                            self._quote_identifier(col) for col in self.config.upsert_key
                        )
                        update_clause = ', '.join(
                            f"{self._quote_identifier(col)} = EXCLUDED.{self._quote_identifier(col)}"
                            for col in columns if col not in self.config.upsert_key
                        )
                        
                        insert_query = f"""
                            INSERT INTO {table_name} ({column_names})
                            VALUES ({placeholders})
                            ON CONFLICT ({conflict_columns})
                            DO UPDATE SET {update_clause}
                        """
                    else:
                        # Simple insert
                        insert_query = f"""
                            INSERT INTO {table_name} ({column_names})
                            VALUES ({placeholders})
                        """
                    
                    # Prepare data for bulk insert
                    data_tuples = [
                        tuple(record.get(col) for col in columns)
                        for record in records
                    ]
                    
                    # Execute bulk insert
                    cursor.executemany(insert_query, data_tuples)
                    
                    self._connection.commit()
                    return len(records)
        
        except Exception as e:
            self._connection.rollback()
            context.record_error(e, "postgresql_write")
            raise
    
    def _quote_identifier(self, identifier: str) -> str:
        """Quote SQL identifier."""
        return f'"{identifier}"'
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary representation."""
        return {
            'type': 'postgresql_sink',
            'config': {
                'host': self.config.host,
                'port': self.config.port,
                'database': self.config.database,
                'table': self.config.table,
                'write_mode': self.config.write_mode,
                'upsert_key': self.config.upsert_key,
            }
        }


# Convenience factory functions
def PostgreSQLSource(connection_string: str, table: str = None, query: str = None, **kwargs):
    """Create PostgreSQL source from connection string."""
    config = _parse_postgres_connection_string(connection_string)
    config.table = table
    config.query = query
    
    # Apply additional config
    for key, value in kwargs.items():
        if hasattr(config, key):
            setattr(config, key, value)
    
    return PostgreSQLSource(config)


def PostgreSQLSink(connection_string: str, table: str, **kwargs):
    """Create PostgreSQL sink from connection string."""
    config = _parse_postgres_connection_string(connection_string)
    config.table = table
    
    # Apply additional config
    for key, value in kwargs.items():
        if hasattr(config, key):
            setattr(config, key, value)
    
    return PostgreSQLSink(config)


def _parse_postgres_connection_string(connection_string: str) -> DatabaseConfig:
    """Parse PostgreSQL connection string into config."""
    parsed = urlparse(connection_string)
    
    return DatabaseConfig(
        host=parsed.hostname or 'localhost',
        port=parsed.port or 5432,
        database=parsed.path.lstrip('/') if parsed.path else '',
        username=parsed.username,
        password=parsed.password,
    )