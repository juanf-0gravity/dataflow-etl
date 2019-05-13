"""
DataFlow Base Connectors

Abstract base classes and interfaces for all data connectors.
Defines the contract that all sources and sinks must implement.
"""

from abc import ABC, abstractmethod
from typing import Iterator, Dict, Any, Optional, List
from dataclasses import dataclass
import logging

from dataflow.core.context import ExecutionContext


@dataclass
class ConnectionConfig:
    """Base configuration for connectors."""
    connection_string: Optional[str] = None
    timeout: int = 30
    retry_attempts: int = 3
    retry_delay: float = 1.0
    pool_size: int = 5
    max_overflow: int = 10
    
    # Authentication
    username: Optional[str] = None
    password: Optional[str] = None
    auth_token: Optional[str] = None
    
    # SSL/TLS
    use_ssl: bool = False
    ssl_cert_path: Optional[str] = None
    ssl_key_path: Optional[str] = None
    ssl_ca_path: Optional[str] = None
    verify_ssl: bool = True


class Connector(ABC):
    """
    Abstract base class for all data connectors.
    
    Provides common functionality for connection management,
    error handling, and resource cleanup.
    """
    
    def __init__(self, config: ConnectionConfig):
        self.config = config
        self.logger = logging.getLogger(self.__class__.__name__)
        self._connection = None
        self._is_connected = False
    
    @abstractmethod
    def connect(self) -> None:
        """Establish connection to the data source/sink."""
        pass
    
    @abstractmethod
    def disconnect(self) -> None:
        """Close connection and cleanup resources."""
        pass
    
    @abstractmethod
    def test_connection(self) -> bool:
        """Test if connection is working."""
        pass
    
    @abstractmethod
    def validate_config(self) -> List[str]:
        """Validate configuration and return any errors."""
        pass
    
    @abstractmethod
    def get_schema(self) -> Optional[Dict[str, Any]]:
        """Get schema information if available."""
        pass
    
    @abstractmethod
    def to_dict(self) -> Dict[str, Any]:
        """Convert connector to dictionary representation."""
        pass
    
    @property
    def is_connected(self) -> bool:
        """Check if connector is connected."""
        return self._is_connected
    
    def __enter__(self):
        """Context manager entry."""
        self.connect()
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit."""
        self.disconnect()


class Source(Connector):
    """
    Abstract base class for data sources.
    
    Sources are responsible for extracting data from external systems
    and providing it as an iterator of records.
    """
    
    @abstractmethod
    def read(self, context: ExecutionContext) -> Iterator[Dict[str, Any]]:
        """
        Read data from source and return as iterator.
        
        Args:
            context: Execution context with configuration and state
            
        Returns:
            Iterator of records as dictionaries
        """
        pass
    
    @abstractmethod
    def estimate_count(self, context: ExecutionContext) -> Optional[int]:
        """
        Estimate number of records to be read.
        
        Returns:
            Estimated record count or None if unknown
        """
        pass
    
    def supports_incremental(self) -> bool:
        """Check if source supports incremental loading."""
        return False
    
    def get_incremental_key(self) -> Optional[str]:
        """Get the field used for incremental loading."""
        return None
    
    def get_last_modified(self, context: ExecutionContext) -> Optional[Any]:
        """Get last modification timestamp/value for incremental loading."""
        return None


class Sink(Connector):
    """
    Abstract base class for data sinks.
    
    Sinks are responsible for loading processed data into external systems.
    """
    
    @abstractmethod
    def write(self, data: Iterator[Dict[str, Any]], context: ExecutionContext) -> int:
        """
        Write data to sink.
        
        Args:
            data: Iterator of records to write
            context: Execution context with configuration and state
            
        Returns:
            Number of records written
        """
        pass
    
    @abstractmethod
    def create_table_if_not_exists(self, schema: Dict[str, Any]) -> None:
        """Create target table/collection if it doesn't exist."""
        pass
    
    def supports_upsert(self) -> bool:
        """Check if sink supports upsert operations."""
        return False
    
    def supports_transactions(self) -> bool:
        """Check if sink supports transactions."""
        return False
    
    def get_write_mode(self) -> str:
        """Get write mode: append, overwrite, merge."""
        return "append"
    
    def pre_write_hook(self, context: ExecutionContext) -> None:
        """Hook called before writing data."""
        pass
    
    def post_write_hook(self, context: ExecutionContext, records_written: int) -> None:
        """Hook called after writing data."""
        pass


class BatchSource(Source):
    """
    Base class for batch data sources.
    
    Provides common functionality for sources that read data in batches
    rather than streaming one record at a time.
    """
    
    def __init__(self, config: ConnectionConfig, batch_size: int = 1000):
        super().__init__(config)
        self.batch_size = batch_size
    
    @abstractmethod
    def read_batch(self, offset: int, limit: int, context: ExecutionContext) -> List[Dict[str, Any]]:
        """Read a batch of records."""
        pass
    
    def read(self, context: ExecutionContext) -> Iterator[Dict[str, Any]]:
        """Default implementation using batch reading."""
        offset = 0
        while True:
            batch = self.read_batch(offset, self.batch_size, context)
            if not batch:
                break
            
            for record in batch:
                yield record
                context.increment_records_read()
            
            offset += len(batch)
            
            # Check if we got less than batch size (end of data)
            if len(batch) < self.batch_size:
                break


class StreamSource(Source):
    """
    Base class for streaming data sources.
    
    Provides common functionality for sources that provide continuous
    streams of data (e.g., message queues, event streams).
    """
    
    def __init__(self, config: ConnectionConfig, poll_timeout: float = 1.0):
        super().__init__(config)
        self.poll_timeout = poll_timeout
        self._stop_requested = False
    
    @abstractmethod
    def poll(self, timeout: float) -> Optional[Dict[str, Any]]:
        """Poll for next record."""
        pass
    
    def read(self, context: ExecutionContext) -> Iterator[Dict[str, Any]]:
        """Default implementation using polling."""
        while not self._stop_requested:
            record = self.poll(self.poll_timeout)
            if record:
                yield record
                context.increment_records_read()
    
    def stop(self) -> None:
        """Request to stop streaming."""
        self._stop_requested = True


class BatchSink(Sink):
    """
    Base class for batch data sinks.
    
    Buffers records and writes them in batches for better performance.
    """
    
    def __init__(self, config: ConnectionConfig, batch_size: int = 1000):
        super().__init__(config)
        self.batch_size = batch_size
    
    @abstractmethod
    def write_batch(self, records: List[Dict[str, Any]], context: ExecutionContext) -> int:
        """Write a batch of records."""
        pass
    
    def write(self, data: Iterator[Dict[str, Any]], context: ExecutionContext) -> int:
        """Default implementation using batch writing."""
        batch = []
        total_written = 0
        
        try:
            for record in data:
                batch.append(record)
                
                if len(batch) >= self.batch_size:
                    written = self.write_batch(batch, context)
                    total_written += written
                    context.increment_records_written(written)
                    batch.clear()
            
            # Write remaining records
            if batch:
                written = self.write_batch(batch, context)
                total_written += written
                context.increment_records_written(written)
            
            return total_written
            
        except Exception as e:
            self.logger.error(f"Error writing batch: {e}")
            context.record_error(e, "batch_write")
            raise


class ConnectorRegistry:
    """Registry for managing available connectors."""
    
    def __init__(self):
        self._sources: Dict[str, type] = {}
        self._sinks: Dict[str, type] = {}
    
    def register_source(self, name: str, source_class: type) -> None:
        """Register a source connector."""
        if not issubclass(source_class, Source):
            raise TypeError(f"{source_class} must be a subclass of Source")
        self._sources[name] = source_class
    
    def register_sink(self, name: str, sink_class: type) -> None:
        """Register a sink connector."""
        if not issubclass(sink_class, Sink):
            raise TypeError(f"{sink_class} must be a subclass of Sink")
        self._sinks[name] = sink_class
    
    def get_source(self, name: str) -> Optional[type]:
        """Get source connector class by name."""
        return self._sources.get(name)
    
    def get_sink(self, name: str) -> Optional[type]:
        """Get sink connector class by name."""
        return self._sinks.get(name)
    
    def list_sources(self) -> List[str]:
        """List all registered sources."""
        return list(self._sources.keys())
    
    def list_sinks(self) -> List[str]:
        """List all registered sinks."""
        return list(self._sinks.keys())


# Global registry instance
connector_registry = ConnectorRegistry()