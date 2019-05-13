"""
DataFlow File Connectors

File system source and sink implementations supporting various formats
including CSV, JSON, Parquet, and Avro. Supports local filesystem,
S3, GCS, and other cloud storage systems.
"""

import os
import json
import csv
import gzip
from typing import Dict, Any, Optional, List, Iterator, Union
from dataclasses import dataclass
from pathlib import Path
import logging
from io import TextIOWrapper, BytesIO

try:
    import pandas as pd
    PANDAS_AVAILABLE = True
except ImportError:
    PANDAS_AVAILABLE = False

try:
    import pyarrow.parquet as pq
    import pyarrow as pa
    PYARROW_AVAILABLE = True
except ImportError:
    PYARROW_AVAILABLE = False

try:
    import boto3
    from botocore.exceptions import ClientError
    BOTO3_AVAILABLE = True
except ImportError:
    BOTO3_AVAILABLE = False

from dataflow.connectors.base import Source, Sink, ConnectionConfig, BatchSource
from dataflow.core.context import ExecutionContext


@dataclass
class FileConfig(ConnectionConfig):
    """Configuration for file connectors."""
    # File path/pattern
    file_path: str = ""
    file_pattern: Optional[str] = None  # Glob pattern for multiple files
    
    # Format settings
    file_format: str = "csv"  # csv, json, jsonl, parquet, avro
    encoding: str = "utf-8"
    compression: Optional[str] = None  # gzip, bzip2, xz
    
    # CSV specific
    delimiter: str = ","
    quote_char: str = '"'
    escape_char: Optional[str] = None
    header: bool = True
    skip_rows: int = 0
    
    # JSON specific
    json_lines: bool = False  # JSONL format
    json_path: Optional[str] = None  # JSONPath for extracting data
    
    # Cloud storage
    aws_access_key_id: Optional[str] = None
    aws_secret_access_key: Optional[str] = None
    aws_region: str = "us-east-1"
    s3_bucket: Optional[str] = None
    
    # Performance
    chunk_size: int = 10000
    buffer_size: int = 8192


class LocalFileSource(BatchSource):
    """Local file system source connector."""
    
    def __init__(self, config: FileConfig):
        super().__init__(config, batch_size=config.chunk_size)
        self.config: FileConfig = config
        self._file_handle = None
        self._file_list = []
        self._current_file_index = 0
    
    def connect(self) -> None:
        """Prepare file access."""
        if self.config.file_pattern:
            # Multiple files using glob pattern
            import glob
            self._file_list = glob.glob(self.config.file_pattern)
            self._file_list.sort()  # Process files in sorted order
        else:
            # Single file
            self._file_list = [self.config.file_path]
        
        if not self._file_list:
            raise FileNotFoundError(f"No files found matching pattern: {self.config.file_pattern or self.config.file_path}")
        
        self._is_connected = True
        self.logger.info(f"Found {len(self._file_list)} file(s) to process")
    
    def disconnect(self) -> None:
        """Close file handles."""
        if self._file_handle:
            self._file_handle.close()
            self._file_handle = None
        self._is_connected = False
    
    def test_connection(self) -> bool:
        """Test file access."""
        try:
            for file_path in self._file_list:
                if not os.path.exists(file_path):
                    return False
                if not os.access(file_path, os.R_OK):
                    return False
            return True
        except Exception:
            return False
    
    def validate_config(self) -> List[str]:
        """Validate file configuration."""
        errors = []
        
        if not self.config.file_path and not self.config.file_pattern:
            errors.append("Either file_path or file_pattern must be specified")
        
        if self.config.file_format not in ['csv', 'json', 'jsonl', 'parquet', 'avro']:
            errors.append(f"Unsupported file format: {self.config.file_format}")
        
        if self.config.file_format == 'parquet' and not PYARROW_AVAILABLE:
            errors.append("PyArrow is required for Parquet format")
        
        return errors
    
    def get_schema(self) -> Optional[Dict[str, Any]]:
        """Get schema information from file."""
        if not self._file_list:
            return None
        
        try:
            first_file = self._file_list[0]
            
            if self.config.file_format == 'csv':
                return self._get_csv_schema(first_file)
            elif self.config.file_format == 'parquet' and PYARROW_AVAILABLE:
                return self._get_parquet_schema(first_file)
            elif self.config.file_format in ['json', 'jsonl']:
                return self._get_json_schema(first_file)
        
        except Exception as e:
            self.logger.warning(f"Failed to get schema: {e}")
        
        return None
    
    def estimate_count(self, context: ExecutionContext) -> Optional[int]:
        """Estimate number of records."""
        total_count = 0
        
        try:
            for file_path in self._file_list:
                count = self._estimate_file_count(file_path)
                if count is not None:
                    total_count += count
                else:
                    return None  # Unknown count
            
            return total_count
            
        except Exception as e:
            self.logger.warning(f"Failed to estimate count: {e}")
            return None
    
    def read(self, context: ExecutionContext) -> Iterator[Dict[str, Any]]:
        """Read data from files."""
        for file_path in self._file_list:
            self.logger.info(f"Processing file: {file_path}")
            
            try:
                yield from self._read_file(file_path, context)
            except Exception as e:
                context.record_error(e, f"file_read:{file_path}")
                if context.get_config('stop_on_file_error', False):
                    raise
                else:
                    self.logger.error(f"Error reading file {file_path}, skipping: {e}")
                    continue
    
    def _read_file(self, file_path: str, context: ExecutionContext) -> Iterator[Dict[str, Any]]:
        """Read data from a single file."""
        file_handle = self._open_file(file_path)
        
        try:
            if self.config.file_format == 'csv':
                yield from self._read_csv(file_handle, context)
            elif self.config.file_format == 'json':
                yield from self._read_json(file_handle, context)
            elif self.config.file_format == 'jsonl':
                yield from self._read_jsonl(file_handle, context)
            elif self.config.file_format == 'parquet':
                yield from self._read_parquet(file_path, context)
            else:
                raise ValueError(f"Unsupported format: {self.config.file_format}")
                
        finally:
            if file_handle != self._file_handle:
                file_handle.close()
    
    def _open_file(self, file_path: str):
        """Open file with appropriate compression handling."""
        if self.config.compression == 'gzip':
            return gzip.open(file_path, 'rt', encoding=self.config.encoding)
        else:
            return open(file_path, 'r', encoding=self.config.encoding)
    
    def _read_csv(self, file_handle, context: ExecutionContext) -> Iterator[Dict[str, Any]]:
        """Read CSV file."""
        # Skip initial rows if configured
        for _ in range(self.config.skip_rows):
            next(file_handle, None)
        
        csv_reader = csv.DictReader(
            file_handle,
            delimiter=self.config.delimiter,
            quotechar=self.config.quote_char,
            escapechar=self.config.escape_char
        )
        
        for row in csv_reader:
            context.increment_records_read()
            yield dict(row)
    
    def _read_json(self, file_handle, context: ExecutionContext) -> Iterator[Dict[str, Any]]:
        """Read JSON file."""
        data = json.load(file_handle)
        
        # Handle different JSON structures
        if isinstance(data, list):
            for item in data:
                context.increment_records_read()
                yield item
        elif isinstance(data, dict):
            context.increment_records_read()
            yield data
        else:
            raise ValueError("JSON file must contain an object or array")
    
    def _read_jsonl(self, file_handle, context: ExecutionContext) -> Iterator[Dict[str, Any]]:
        """Read JSONL (JSON Lines) file."""
        for line in file_handle:
            line = line.strip()
            if line:
                try:
                    record = json.loads(line)
                    context.increment_records_read()
                    yield record
                except json.JSONDecodeError as e:
                    context.record_warning(f"Invalid JSON line: {line}", details={'error': str(e)})
    
    def _read_parquet(self, file_path: str, context: ExecutionContext) -> Iterator[Dict[str, Any]]:
        """Read Parquet file."""
        if not PYARROW_AVAILABLE:
            raise ImportError("PyArrow is required for Parquet format")
        
        parquet_file = pq.ParquetFile(file_path)
        
        for batch in parquet_file.iter_batches(batch_size=self.config.chunk_size):
            df = batch.to_pandas()
            
            for _, row in df.iterrows():
                context.increment_records_read()
                yield row.to_dict()
    
    def _get_csv_schema(self, file_path: str) -> Dict[str, Any]:
        """Get CSV schema."""
        with self._open_file(file_path) as f:
            # Skip initial rows
            for _ in range(self.config.skip_rows):
                next(f, None)
            
            reader = csv.DictReader(f, delimiter=self.config.delimiter)
            fieldnames = reader.fieldnames or []
            
            return {
                'format': 'csv',
                'columns': [{'name': name, 'type': 'string'} for name in fieldnames]
            }
    
    def _get_json_schema(self, file_path: str) -> Dict[str, Any]:
        """Get JSON schema (simplified)."""
        with self._open_file(file_path) as f:
            if self.config.file_format == 'jsonl':
                # Read first line only
                first_line = f.readline().strip()
                if first_line:
                    sample = json.loads(first_line)
                else:
                    return {'format': 'jsonl', 'columns': []}
            else:
                sample = json.load(f)
                if isinstance(sample, list) and sample:
                    sample = sample[0]
            
            if isinstance(sample, dict):
                columns = [{'name': key, 'type': type(value).__name__} for key, value in sample.items()]
                return {'format': self.config.file_format, 'columns': columns}
        
        return {'format': self.config.file_format, 'columns': []}
    
    def _get_parquet_schema(self, file_path: str) -> Dict[str, Any]:
        """Get Parquet schema."""
        if not PYARROW_AVAILABLE:
            return None
        
        parquet_file = pq.ParquetFile(file_path)
        schema = parquet_file.schema
        
        columns = []
        for field in schema:
            columns.append({
                'name': field.name,
                'type': str(field.type),
                'nullable': field.nullable
            })
        
        return {'format': 'parquet', 'columns': columns}
    
    def _estimate_file_count(self, file_path: str) -> Optional[int]:
        """Estimate record count for a file."""
        try:
            if self.config.file_format == 'csv':
                with self._open_file(file_path) as f:
                    # Skip header and initial rows
                    for _ in range(self.config.skip_rows + (1 if self.config.header else 0)):
                        next(f, None)
                    
                    return sum(1 for _ in f)
            
            elif self.config.file_format == 'jsonl':
                with self._open_file(file_path) as f:
                    return sum(1 for line in f if line.strip())
            
            elif self.config.file_format == 'parquet' and PYARROW_AVAILABLE:
                parquet_file = pq.ParquetFile(file_path)
                return parquet_file.metadata.num_rows
            
        except Exception:
            pass
        
        return None
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary representation."""
        return {
            'type': 'local_file_source',
            'config': {
                'file_path': self.config.file_path,
                'file_pattern': self.config.file_pattern,
                'file_format': self.config.file_format,
                'encoding': self.config.encoding,
                'compression': self.config.compression,
            }
        }


class LocalFileSink(Sink):
    """Local file system sink connector."""
    
    def __init__(self, config: FileConfig):
        super().__init__(config)
        self.config: FileConfig = config
        self._file_handle = None
        self._csv_writer = None
        self._records_written = 0
    
    def connect(self) -> None:
        """Prepare file for writing."""
        # Ensure directory exists
        file_path = Path(self.config.file_path)
        file_path.parent.mkdir(parents=True, exist_ok=True)
        
        self._is_connected = True
        self.logger.info(f"Prepared file for writing: {self.config.file_path}")
    
    def disconnect(self) -> None:
        """Close file handles."""
        if self._file_handle:
            self._file_handle.close()
            self._file_handle = None
        self._csv_writer = None
        self._is_connected = False
    
    def test_connection(self) -> bool:
        """Test file write access."""
        try:
            file_path = Path(self.config.file_path)
            # Check if parent directory exists and is writable
            parent_dir = file_path.parent
            return parent_dir.exists() and os.access(parent_dir, os.W_OK)
        except Exception:
            return False
    
    def validate_config(self) -> List[str]:
        """Validate file configuration."""
        errors = []
        
        if not self.config.file_path:
            errors.append("file_path is required for sink")
        
        if self.config.file_format not in ['csv', 'json', 'jsonl', 'parquet']:
            errors.append(f"Unsupported file format for sink: {self.config.file_format}")
        
        return errors
    
    def get_schema(self) -> Optional[Dict[str, Any]]:
        """Get schema information."""
        return None
    
    def create_table_if_not_exists(self, schema: Dict[str, Any]) -> None:
        """Create file if needed (no-op for files)."""
        pass
    
    def write(self, data: Iterator[Dict[str, Any]], context: ExecutionContext) -> int:
        """Write data to file."""
        self._open_file_for_writing()
        
        try:
            for record in data:
                self._write_record(record, context)
                self._records_written += 1
                context.increment_records_written()
            
            return self._records_written
            
        finally:
            self.disconnect()
    
    def _open_file_for_writing(self):
        """Open file for writing with appropriate format."""
        mode = 'w' if self.config.file_format in ['csv', 'json', 'jsonl'] else 'wb'
        
        if self.config.compression == 'gzip':
            self._file_handle = gzip.open(
                self.config.file_path, 
                mode + 't' if 'w' in mode else mode,
                encoding=self.config.encoding if 'w' in mode else None
            )
        else:
            self._file_handle = open(
                self.config.file_path,
                mode,
                encoding=self.config.encoding if 'w' in mode else None
            )
    
    def _write_record(self, record: Dict[str, Any], context: ExecutionContext):
        """Write a single record."""
        if self.config.file_format == 'csv':
            self._write_csv_record(record)
        elif self.config.file_format == 'jsonl':
            self._write_jsonl_record(record)
        elif self.config.file_format == 'json':
            self._write_json_record(record)
        else:
            raise ValueError(f"Unsupported format for writing: {self.config.file_format}")
    
    def _write_csv_record(self, record: Dict[str, Any]):
        """Write CSV record."""
        if not self._csv_writer:
            # Initialize CSV writer with field names from first record
            fieldnames = list(record.keys())
            self._csv_writer = csv.DictWriter(
                self._file_handle,
                fieldnames=fieldnames,
                delimiter=self.config.delimiter,
                quotechar=self.config.quote_char,
                escapechar=self.config.escape_char
            )
            
            if self.config.header:
                self._csv_writer.writeheader()
        
        self._csv_writer.writerow(record)
    
    def _write_jsonl_record(self, record: Dict[str, Any]):
        """Write JSONL record."""
        json.dump(record, self._file_handle, ensure_ascii=False)
        self._file_handle.write('\n')
    
    def _write_json_record(self, record: Dict[str, Any]):
        """Write JSON record (accumulate and write at end)."""
        # For JSON format, we need to accumulate all records
        # This is not memory efficient for large datasets
        if not hasattr(self, '_json_records'):
            self._json_records = []
        self._json_records.append(record)
        
        # Write all records at once when done
        # Note: This should be called in a finalize method
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary representation."""
        return {
            'type': 'local_file_sink',
            'config': {
                'file_path': self.config.file_path,
                'file_format': self.config.file_format,
                'encoding': self.config.encoding,
                'compression': self.config.compression,
            }
        }


# Convenience factory functions
def CSVSource(file_path: str, **kwargs) -> LocalFileSource:
    """Create CSV file source."""
    config = FileConfig(file_path=file_path, file_format='csv')
    
    # Apply additional config
    for key, value in kwargs.items():
        if hasattr(config, key):
            setattr(config, key, value)
    
    return LocalFileSource(config)


def JSONLSource(file_path: str, **kwargs) -> LocalFileSource:
    """Create JSONL file source."""
    config = FileConfig(file_path=file_path, file_format='jsonl')
    
    for key, value in kwargs.items():
        if hasattr(config, key):
            setattr(config, key, value)
    
    return LocalFileSource(config)


def CSVSink(file_path: str, **kwargs) -> LocalFileSink:
    """Create CSV file sink."""
    config = FileConfig(file_path=file_path, file_format='csv')
    
    for key, value in kwargs.items():
        if hasattr(config, key):
            setattr(config, key, value)
    
    return LocalFileSink(config)


def JSONLSink(file_path: str, **kwargs) -> LocalFileSink:
    """Create JSONL file sink."""
    config = FileConfig(file_path=file_path, file_format='jsonl')
    
    for key, value in kwargs.items():
        if hasattr(config, key):
            setattr(config, key, value)
    
    return LocalFileSink(config)