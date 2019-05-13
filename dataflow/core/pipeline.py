"""
DataFlow Pipeline

Core pipeline abstraction that represents a complete ETL workflow
from source to sink with optional transformations and validations.
"""

import uuid
import time
from datetime import datetime
from enum import Enum
from typing import List, Optional, Dict, Any, Union
from dataclasses import dataclass, field

# Simplified imports for now - still figuring out architecture
# from dataflow.connectors.base import Source, Sink  
# from dataflow.processors.base import Processor
# from dataflow.quality.validator import Validator


class PipelineStatus(Enum):
    """Pipeline execution status."""
    CREATED = "created"
    SCHEDULED = "scheduled"
    RUNNING = "running" 
    SUCCESS = "success"
    FAILED = "failed"
    CANCELLED = "cancelled"
    PAUSED = "paused"


@dataclass
class PipelineConfig:
    """Pipeline configuration settings."""
    # Execution settings
    max_parallelism: int = 4
    batch_size: int = 1000
    checkpoint_interval: int = 300
    
    # Error handling
    error_tolerance: float = 0.05  # 5% error threshold
    retry_attempts: int = 3
    retry_backoff: float = 2.0
    
    # Resource limits
    memory_limit: Optional[str] = None  # e.g., "2Gi"
    cpu_limit: Optional[str] = None     # e.g., "500m"
    
    # Monitoring
    enable_metrics: bool = True
    enable_alerting: bool = True
    enable_lineage: bool = True


@dataclass 
class PipelineMetrics:
    """Pipeline execution metrics."""
    execution_count: int = 0
    success_count: int = 0
    failure_count: int = 0
    total_records_processed: int = 0
    total_execution_time: float = 0.0
    average_execution_time: float = 0.0
    last_execution: Optional[float] = None
    last_success: Optional[float] = None
    last_failure: Optional[float] = None
    error_rate: float = 0.0


class Pipeline:
    """
    Represents a complete ETL pipeline with source, transformations, and sink.
    
    A pipeline defines a directed acyclic graph (DAG) of data processing steps:
    1. Extract data from a source
    2. Apply zero or more transformations/processors
    3. Validate data quality (optional)
    4. Load data to a sink
    
    Example:
        pipeline = Pipeline("user_events_etl")
        pipeline.source(PostgreSQLSource(...))
        pipeline.transform(UserEventsTransformer())
        pipeline.validate(DataQualityValidator())
        pipeline.sink(S3Sink(...))
        pipeline.schedule("0 * * * *")  # Every hour
    """
    
    def __init__(
        self,
        id: str,
        name: Optional[str] = None,
        description: Optional[str] = None,
        config: Optional[PipelineConfig] = None
    ):
        self.id = id
        self.name = name or id
        self.description = description or f"Pipeline {id}"
        self.config = config or PipelineConfig()
        
        # Pipeline components
        self.source: Optional[Source] = None
        self.processors: List[Processor] = []
        self.validator: Optional[Validator] = None
        self.sink: Optional[Sink] = None
        
        # Execution state
        self.status = PipelineStatus.CREATED
        self.metrics = PipelineMetrics()
        self.schedule_cron: Optional[str] = None
        self.tags: Dict[str, str] = {}
        self.metadata: Dict[str, Any] = {}
        
        # Timestamps
        self.created_at = time.time()
        self.updated_at = time.time()
        
    @property
    def execution_count(self) -> int:
        """Get total execution count."""
        return self.metrics.execution_count
    
    @property
    def success_count(self) -> int:
        """Get successful execution count."""
        return self.metrics.success_count
    
    @property
    def failure_count(self) -> int:
        """Get failed execution count."""
        return self.metrics.failure_count
    
    @property
    def last_execution(self) -> Optional[float]:
        """Get timestamp of last execution."""
        return self.metrics.last_execution
    
    @property
    def error_rate(self) -> float:
        """Calculate current error rate."""
        if self.metrics.execution_count == 0:
            return 0.0
        return self.metrics.failure_count / self.metrics.execution_count
    
    def set_source(self, source: Source) -> 'Pipeline':
        """Set the data source for this pipeline."""
        if not isinstance(source, Source):
            raise TypeError("source must be an instance of Source")
        
        self.source = source
        self.updated_at = time.time()
        return self
    
    def add_processor(self, processor: Processor) -> 'Pipeline':
        """Add a data processor to the pipeline."""
        if not isinstance(processor, Processor):
            raise TypeError("processor must be an instance of Processor")
        
        self.processors.append(processor)
        self.updated_at = time.time()
        return self
    
    def set_validator(self, validator: Validator) -> 'Pipeline':
        """Set data quality validator for this pipeline."""
        if not isinstance(validator, Validator):
            raise TypeError("validator must be an instance of Validator")
        
        self.validator = validator
        self.updated_at = time.time()
        return self
    
    def set_sink(self, sink: Sink) -> 'Pipeline':
        """Set the data sink for this pipeline."""
        if not isinstance(sink, Sink):
            raise TypeError("sink must be an instance of Sink")
        
        self.sink = sink
        self.updated_at = time.time()
        return self
    
    def schedule(self, cron_expression: str) -> 'Pipeline':
        """Set cron schedule for this pipeline."""
        # TODO: Validate cron expression
        self.schedule_cron = cron_expression
        self.status = PipelineStatus.SCHEDULED
        self.updated_at = time.time()
        return self
    
    def add_tag(self, key: str, value: str) -> 'Pipeline':
        """Add a tag to this pipeline."""
        self.tags[key] = value
        self.updated_at = time.time()
        return self
    
    def set_metadata(self, key: str, value: Any) -> 'Pipeline':
        """Set metadata for this pipeline."""
        self.metadata[key] = value
        self.updated_at = time.time()
        return self
    
    def validate_configuration(self) -> List[str]:
        """Validate pipeline configuration and return any errors."""
        errors = []
        
        if not self.source:
            errors.append("Pipeline must have a source")
        
        if not self.sink:
            errors.append("Pipeline must have a sink")
        
        # Validate processor chain
        for i, processor in enumerate(self.processors):
            try:
                processor.validate_config()
            except Exception as e:
                errors.append(f"Processor {i} validation failed: {str(e)}")
        
        # Validate source configuration
        if self.source:
            try:
                self.source.validate_config()
            except Exception as e:
                errors.append(f"Source validation failed: {str(e)}")
        
        # Validate sink configuration
        if self.sink:
            try:
                self.sink.validate_config()
            except Exception as e:
                errors.append(f"Sink validation failed: {str(e)}")
        
        # Validate validator configuration
        if self.validator:
            try:
                self.validator.validate_config()
            except Exception as e:
                errors.append(f"Validator validation failed: {str(e)}")
        
        return errors
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert pipeline to dictionary representation."""
        return {
            'id': self.id,
            'name': self.name,
            'description': self.description,
            'status': self.status.value,
            'config': {
                'max_parallelism': self.config.max_parallelism,
                'batch_size': self.config.batch_size,
                'error_tolerance': self.config.error_tolerance,
                'retry_attempts': self.config.retry_attempts,
            },
            'metrics': {
                'execution_count': self.metrics.execution_count,
                'success_count': self.metrics.success_count,
                'failure_count': self.metrics.failure_count,
                'error_rate': self.error_rate,
                'last_execution': self.metrics.last_execution,
                'average_execution_time': self.metrics.average_execution_time,
            },
            'schedule_cron': self.schedule_cron,
            'tags': self.tags,
            'metadata': self.metadata,
            'created_at': self.created_at,
            'updated_at': self.updated_at,
            'source': self.source.to_dict() if self.source else None,
            'processors': [p.to_dict() for p in self.processors],
            'validator': self.validator.to_dict() if self.validator else None,
            'sink': self.sink.to_dict() if self.sink else None,
        }
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'Pipeline':
        """Create pipeline from dictionary representation."""
        # TODO: Implement deserialization from dict
        # This would involve reconstructing source, processors, validator, and sink
        # from their dictionary representations
        raise NotImplementedError("Pipeline deserialization not yet implemented")
    
    def clone(self, new_id: str) -> 'Pipeline':
        """Create a copy of this pipeline with a new ID."""
        cloned = Pipeline(
            id=new_id,
            name=f"{self.name} (copy)",
            description=self.description,
            config=self.config
        )
        
        # Copy components (shallow copy - references same objects)
        cloned.source = self.source
        cloned.processors = self.processors.copy()
        cloned.validator = self.validator
        cloned.sink = self.sink
        cloned.schedule_cron = self.schedule_cron
        cloned.tags = self.tags.copy()
        cloned.metadata = self.metadata.copy()
        
        return cloned
    
    def __repr__(self) -> str:
        """String representation of pipeline."""
        return (
            f"Pipeline(id='{self.id}', name='{self.name}', "
            f"status={self.status.value}, processors={len(self.processors)})"
        )


class PipelineBuilder:
    """
    Fluent builder for creating pipelines with a more readable API.
    
    Example:
        pipeline = (PipelineBuilder("user_analytics")
                   .description("Process user events for analytics")
                   .source(PostgreSQLSource(...))
                   .transform(UserEventsTransformer())
                   .validate(DataQualityValidator())
                   .sink(S3Sink(...))
                   .schedule("0 2 * * *")
                   .tag("team", "data-engineering")
                   .build())
    """
    
    def __init__(self, pipeline_id: str):
        self.pipeline = Pipeline(pipeline_id)
    
    def name(self, name: str) -> 'PipelineBuilder':
        """Set pipeline name."""
        self.pipeline.name = name
        return self
    
    def description(self, description: str) -> 'PipelineBuilder':
        """Set pipeline description."""
        self.pipeline.description = description
        return self
    
    def source(self, source: Source) -> 'PipelineBuilder':
        """Set pipeline source."""
        self.pipeline.set_source(source)
        return self
    
    def transform(self, processor: Processor) -> 'PipelineBuilder':
        """Add transformation processor."""
        self.pipeline.add_processor(processor)
        return self
    
    def validate(self, validator: Validator) -> 'PipelineBuilder':
        """Set data validator."""
        self.pipeline.set_validator(validator)
        return self
    
    def sink(self, sink: Sink) -> 'PipelineBuilder':
        """Set pipeline sink.""" 
        self.pipeline.set_sink(sink)
        return self
    
    def schedule(self, cron_expression: str) -> 'PipelineBuilder':
        """Set pipeline schedule."""
        self.pipeline.schedule(cron_expression)
        return self
    
    def tag(self, key: str, value: str) -> 'PipelineBuilder':
        """Add pipeline tag."""
        self.pipeline.add_tag(key, value)
        return self
    
    def metadata(self, key: str, value: Any) -> 'PipelineBuilder':
        """Set pipeline metadata."""
        self.pipeline.set_metadata(key, value)
        return self
    
    def config(self, config: PipelineConfig) -> 'PipelineBuilder':
        """Set pipeline configuration."""
        self.pipeline.config = config
        return self
    
    def build(self) -> Pipeline:
        """Build and return the configured pipeline."""
        errors = self.pipeline.validate_configuration()
        if errors:
            raise ValueError(f"Pipeline validation failed: {'; '.join(errors)}")
        
        return self.pipeline