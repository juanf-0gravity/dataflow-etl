"""
DataFlow Execution Context

Provides runtime context and state management for pipeline executions,
including configuration, metrics, logging, and inter-component communication.
"""

import time
import uuid
from datetime import datetime
from typing import Dict, Any, Optional, Set
from dataclasses import dataclass, field
from contextlib import contextmanager


@dataclass
class ExecutionMetrics:
    """Runtime metrics for pipeline execution."""
    records_read: int = 0
    records_written: int = 0
    records_filtered: int = 0
    records_failed: int = 0
    bytes_processed: int = 0
    execution_start: Optional[float] = None
    execution_end: Optional[float] = None
    stage_times: Dict[str, float] = field(default_factory=dict)
    error_count: int = 0
    warning_count: int = 0


class ExecutionContext:
    """
    Execution context that carries state and configuration throughout
    a pipeline execution. Provides a centralized way to:
    
    - Track execution metrics
    - Share configuration between components
    - Manage checkpoints and state
    - Handle logging and error reporting
    - Store intermediate results
    """
    
    def __init__(
        self,
        pipeline_id: str,
        execution_id: Optional[str] = None,
        config: Optional[Dict[str, Any]] = None,
        variables: Optional[Dict[str, Any]] = None
    ):
        self.pipeline_id = pipeline_id
        self.execution_id = execution_id or str(uuid.uuid4())
        self.config = config or {}
        self.variables = variables or {}
        
        # Execution state
        self.metrics = ExecutionMetrics()
        self.start_time = time.time()
        self.current_stage: Optional[str] = None
        self.stage_start_time: Optional[float] = None
        
        # Error handling
        self.errors: List[Dict[str, Any]] = []
        self.warnings: List[Dict[str, Any]] = []
        self.has_failures = False
        
        # State management
        self.checkpoints: Dict[str, Any] = {}
        self.temp_data: Dict[str, Any] = {}
        self.processed_offsets: Dict[str, Any] = {}
        
        # Resource tracking
        self.allocated_resources: Set[str] = set()
        
    @property
    def execution_time(self) -> float:
        """Get current execution time in seconds."""
        return time.time() - self.start_time
    
    @property
    def throughput(self) -> float:
        """Calculate current throughput in records/second."""
        if self.execution_time == 0:
            return 0.0
        return self.metrics.records_read / self.execution_time
    
    def get_config(self, key: str, default: Any = None) -> Any:
        """Get configuration value."""
        return self.config.get(key, default)
    
    def set_config(self, key: str, value: Any) -> None:
        """Set configuration value."""
        self.config[key] = value
    
    def get_variable(self, key: str, default: Any = None) -> Any:
        """Get variable value."""
        return self.variables.get(key, default)
    
    def set_variable(self, key: str, value: Any) -> None:
        """Set variable value."""
        self.variables[key] = value
    
    def increment_records_read(self, count: int = 1) -> None:
        """Increment records read counter."""
        self.metrics.records_read += count
    
    def increment_records_written(self, count: int = 1) -> None:
        """Increment records written counter."""
        self.metrics.records_written += count
    
    def increment_records_filtered(self, count: int = 1) -> None:
        """Increment records filtered counter."""
        self.metrics.records_filtered += count
    
    def increment_records_failed(self, count: int = 1) -> None:
        """Increment records failed counter."""
        self.metrics.records_failed += count
        self.has_failures = True
    
    def add_bytes_processed(self, bytes_count: int) -> None:
        """Add to bytes processed counter."""
        self.metrics.bytes_processed += bytes_count
    
    def record_error(
        self,
        error: Exception,
        stage: Optional[str] = None,
        record_data: Optional[Dict[str, Any]] = None
    ) -> None:
        """Record an error during execution."""
        error_info = {
            'timestamp': time.time(),
            'stage': stage or self.current_stage,
            'error_type': type(error).__name__,
            'error_message': str(error),
            'record_data': record_data,
            'execution_id': self.execution_id
        }
        
        self.errors.append(error_info)
        self.metrics.error_count += 1
        self.has_failures = True
    
    def record_warning(
        self,
        message: str,
        stage: Optional[str] = None,
        details: Optional[Dict[str, Any]] = None
    ) -> None:
        """Record a warning during execution."""
        warning_info = {
            'timestamp': time.time(),
            'stage': stage or self.current_stage,
            'message': message,
            'details': details or {},
            'execution_id': self.execution_id
        }
        
        self.warnings.append(warning_info)
        self.metrics.warning_count += 1
    
    @contextmanager
    def stage(self, stage_name: str):
        """Context manager for tracking execution stages."""
        previous_stage = self.current_stage
        previous_start_time = self.stage_start_time
        
        self.current_stage = stage_name
        self.stage_start_time = time.time()
        
        try:
            yield
        finally:
            # Record stage execution time
            if self.stage_start_time:
                stage_time = time.time() - self.stage_start_time
                self.metrics.stage_times[stage_name] = stage_time
            
            # Restore previous stage
            self.current_stage = previous_stage
            self.stage_start_time = previous_start_time
    
    def save_checkpoint(self, key: str, data: Any) -> None:
        """Save checkpoint data."""
        self.checkpoints[key] = {
            'data': data,
            'timestamp': time.time(),
            'execution_id': self.execution_id
        }
    
    def load_checkpoint(self, key: str) -> Optional[Any]:
        """Load checkpoint data."""
        checkpoint = self.checkpoints.get(key)
        return checkpoint['data'] if checkpoint else None
    
    def has_checkpoint(self, key: str) -> bool:
        """Check if checkpoint exists."""
        return key in self.checkpoints
    
    def clear_checkpoint(self, key: str) -> None:
        """Clear checkpoint data."""
        if key in self.checkpoints:
            del self.checkpoints[key]
    
    def set_processed_offset(self, source: str, offset: Any) -> None:
        """Set processed offset for resumable processing."""
        self.processed_offsets[source] = offset
    
    def get_processed_offset(self, source: str) -> Optional[Any]:
        """Get processed offset for resumable processing."""
        return self.processed_offsets.get(source)
    
    def allocate_resource(self, resource_id: str) -> None:
        """Mark resource as allocated."""
        self.allocated_resources.add(resource_id)
    
    def deallocate_resource(self, resource_id: str) -> None:
        """Mark resource as deallocated."""
        self.allocated_resources.discard(resource_id)
    
    def is_resource_allocated(self, resource_id: str) -> bool:
        """Check if resource is allocated."""
        return resource_id in self.allocated_resources
    
    def get_summary(self) -> Dict[str, Any]:
        """Get execution summary."""
        return {
            'execution_id': self.execution_id,
            'pipeline_id': self.pipeline_id,
            'execution_time': self.execution_time,
            'current_stage': self.current_stage,
            'metrics': {
                'records_read': self.metrics.records_read,
                'records_written': self.metrics.records_written,
                'records_filtered': self.metrics.records_filtered,
                'records_failed': self.metrics.records_failed,
                'bytes_processed': self.metrics.bytes_processed,
                'error_count': self.metrics.error_count,
                'warning_count': self.metrics.warning_count,
                'throughput': self.throughput
            },
            'stage_times': dict(self.metrics.stage_times),
            'has_failures': self.has_failures,
            'allocated_resources': len(self.allocated_resources)
        }
    
    def finalize(self) -> Dict[str, Any]:
        """Finalize execution and return final metrics."""
        self.metrics.execution_end = time.time()
        
        final_summary = self.get_summary()
        final_summary['total_execution_time'] = self.metrics.execution_end - self.start_time
        
        # Clear temporary data
        self.temp_data.clear()
        
        return final_summary
    
    def __enter__(self):
        """Context manager entry."""
        self.metrics.execution_start = self.start_time
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit."""
        if exc_type is not None:
            self.record_error(exc_val or Exception("Unknown error"))
        
        self.finalize()
    
    def __repr__(self) -> str:
        """String representation."""
        return (
            f"ExecutionContext(pipeline_id='{self.pipeline_id}', "
            f"execution_id='{self.execution_id}', "
            f"stage='{self.current_stage}', "
            f"records_read={self.metrics.records_read})"
        )