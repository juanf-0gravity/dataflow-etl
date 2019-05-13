"""
DataFlow ETL Engine

The core execution engine responsible for orchestrating data pipelines,
managing resources, and coordinating between different components.
"""

import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor, Future
from typing import Dict, List, Optional, Any
from dataclasses import dataclass
from enum import Enum

from dataflow.core.context import ExecutionContext
from dataflow.core.pipeline import Pipeline, PipelineStatus
from dataflow.connectors.base import Source, Sink
from dataflow.processors.base import Processor
from dataflow.quality.validator import Validator
from dataflow.monitoring.metrics import MetricsCollector
from dataflow.monitoring.alerts import AlertManager


class EngineStatus(Enum):
    """Engine execution status."""
    STOPPED = "stopped"
    STARTING = "starting"
    RUNNING = "running"
    STOPPING = "stopping"
    ERROR = "error"


@dataclass
class EngineConfig:
    """Configuration for ETL Engine."""
    max_workers: int = 4
    max_concurrent_pipelines: int = 10
    heartbeat_interval: int = 30
    checkpoint_interval: int = 300
    enable_monitoring: bool = True
    enable_alerting: bool = True
    retry_attempts: int = 3
    retry_backoff: float = 2.0


class ETLEngine:
    """
    Main ETL Engine responsible for executing and managing data pipelines.
    
    The engine provides:
    - Pipeline orchestration and scheduling
    - Resource management and scaling 
    - Error handling and recovery
    - Monitoring and alerting integration
    - Data lineage tracking
    """
    
    def __init__(self, config: Optional[EngineConfig] = None):
        self.config = config or EngineConfig()
        self.status = EngineStatus.STOPPED
        self.pipelines: Dict[str, Pipeline] = {}
        self.active_executions: Dict[str, Future] = {}
        
        # Core components
        self.executor = ThreadPoolExecutor(max_workers=self.config.max_workers)
        self.metrics = MetricsCollector() if self.config.enable_monitoring else None
        self.alerts = AlertManager() if self.config.enable_alerting else None
        
        # Threading
        self._lock = threading.RLock()
        self._shutdown_event = threading.Event()
        self._heartbeat_thread: Optional[threading.Thread] = None
        
        # Setup logging
        self.logger = logging.getLogger(__name__)
        self.logger.info(f"ETL Engine initialized with config: {self.config}")
    
    def start(self) -> None:
        """Start the ETL engine."""
        with self._lock:
            if self.status != EngineStatus.STOPPED:
                raise RuntimeError(f"Engine is already {self.status.value}")
            
            self.logger.info("Starting ETL Engine...")
            self.status = EngineStatus.STARTING
            
            try:
                # Start monitoring components
                if self.metrics:
                    self.metrics.start()
                if self.alerts:
                    self.alerts.start()
                
                # Start heartbeat thread
                self._heartbeat_thread = threading.Thread(target=self._heartbeat_loop)
                self._heartbeat_thread.daemon = True
                self._heartbeat_thread.start()
                
                self.status = EngineStatus.RUNNING
                self.logger.info("ETL Engine started successfully")
                
                if self.metrics:
                    self.metrics.increment_counter('engine_starts')
                
            except Exception as e:
                self.status = EngineStatus.ERROR
                self.logger.error(f"Failed to start ETL Engine: {e}")
                raise
    
    def stop(self, timeout: int = 30) -> None:
        """Stop the ETL engine gracefully."""
        with self._lock:
            if self.status == EngineStatus.STOPPED:
                return
                
            self.logger.info("Stopping ETL Engine...")
            self.status = EngineStatus.STOPPING
            
            # Signal shutdown
            self._shutdown_event.set()
            
            # Stop all running pipelines
            self._stop_all_pipelines()
            
            # Wait for heartbeat thread
            if self._heartbeat_thread and self._heartbeat_thread.is_alive():
                self._heartbeat_thread.join(timeout=5)
            
            # Shutdown executor
            self.executor.shutdown(wait=True, timeout=timeout)
            
            # Stop monitoring components
            if self.metrics:
                self.metrics.stop()
            if self.alerts:
                self.alerts.stop()
            
            self.status = EngineStatus.STOPPED
            self.logger.info("ETL Engine stopped")
    
    def register_pipeline(self, pipeline: Pipeline) -> None:
        """Register a pipeline with the engine."""
        with self._lock:
            if pipeline.id in self.pipelines:
                raise ValueError(f"Pipeline {pipeline.id} already registered")
            
            self.pipelines[pipeline.id] = pipeline
            self.logger.info(f"Registered pipeline: {pipeline.id}")
            
            if self.metrics:
                self.metrics.increment_counter('pipelines_registered')
    
    def unregister_pipeline(self, pipeline_id: str) -> None:
        """Unregister a pipeline from the engine."""
        with self._lock:
            if pipeline_id not in self.pipelines:
                raise ValueError(f"Pipeline {pipeline_id} not found")
            
            # Stop pipeline if running
            if pipeline_id in self.active_executions:
                self.stop_pipeline(pipeline_id)
            
            del self.pipelines[pipeline_id]
            self.logger.info(f"Unregistered pipeline: {pipeline_id}")
            
            if self.metrics:
                self.metrics.increment_counter('pipelines_unregistered')
    
    def execute_pipeline(self, pipeline_id: str, context: Optional[ExecutionContext] = None) -> Future:
        """Execute a pipeline asynchronously."""
        with self._lock:
            if self.status != EngineStatus.RUNNING:
                raise RuntimeError(f"Engine is not running (status: {self.status.value})")
            
            if pipeline_id not in self.pipelines:
                raise ValueError(f"Pipeline {pipeline_id} not found")
            
            if pipeline_id in self.active_executions:
                raise RuntimeError(f"Pipeline {pipeline_id} is already running")
            
            if len(self.active_executions) >= self.config.max_concurrent_pipelines:
                raise RuntimeError("Maximum concurrent pipelines limit reached")
            
            pipeline = self.pipelines[pipeline_id]
            execution_context = context or ExecutionContext(pipeline_id=pipeline_id)
            
            # Submit for execution
            future = self.executor.submit(self._execute_pipeline_impl, pipeline, execution_context)
            self.active_executions[pipeline_id] = future
            
            self.logger.info(f"Started execution of pipeline: {pipeline_id}")
            
            if self.metrics:
                self.metrics.increment_counter('pipeline_executions_started')
            
            return future
    
    def stop_pipeline(self, pipeline_id: str) -> None:
        """Stop a running pipeline."""
        with self._lock:
            if pipeline_id not in self.active_executions:
                raise ValueError(f"Pipeline {pipeline_id} is not running")
            
            future = self.active_executions[pipeline_id]
            future.cancel()
            
            # Update pipeline status
            if pipeline_id in self.pipelines:
                self.pipelines[pipeline_id].status = PipelineStatus.CANCELLED
            
            del self.active_executions[pipeline_id]
            self.logger.info(f"Stopped pipeline: {pipeline_id}")
            
            if self.metrics:
                self.metrics.increment_counter('pipeline_executions_stopped')
    
    def get_pipeline_status(self, pipeline_id: str) -> Dict[str, Any]:
        """Get status information for a pipeline."""
        if pipeline_id not in self.pipelines:
            raise ValueError(f"Pipeline {pipeline_id} not found")
        
        pipeline = self.pipelines[pipeline_id]
        is_running = pipeline_id in self.active_executions
        
        return {
            'id': pipeline.id,
            'name': pipeline.name,
            'status': pipeline.status.value,
            'is_running': is_running,
            'last_execution': pipeline.last_execution,
            'execution_count': pipeline.execution_count,
            'success_count': pipeline.success_count,
            'failure_count': pipeline.failure_count,
        }
    
    def get_engine_status(self) -> Dict[str, Any]:
        """Get overall engine status."""
        return {
            'status': self.status.value,
            'registered_pipelines': len(self.pipelines),
            'active_executions': len(self.active_executions),
            'worker_threads': self.config.max_workers,
            'uptime': time.time() - getattr(self, '_start_time', time.time()),
        }
    
    def _execute_pipeline_impl(self, pipeline: Pipeline, context: ExecutionContext) -> Dict[str, Any]:
        """Internal pipeline execution implementation."""
        start_time = time.time()
        
        try:
            # Update pipeline status
            pipeline.status = PipelineStatus.RUNNING
            pipeline.last_execution = start_time
            pipeline.execution_count += 1
            
            self.logger.info(f"Executing pipeline {pipeline.id}")
            
            # Execute pipeline stages
            result = self._run_pipeline_stages(pipeline, context)
            
            # Update success metrics
            execution_time = time.time() - start_time
            pipeline.status = PipelineStatus.SUCCESS
            pipeline.success_count += 1
            
            if self.metrics:
                self.metrics.record_histogram('pipeline_execution_time', execution_time)
                self.metrics.increment_counter('pipeline_executions_succeeded')
            
            self.logger.info(f"Pipeline {pipeline.id} completed successfully in {execution_time:.2f}s")
            
            return {
                'status': 'success',
                'execution_time': execution_time,
                'records_processed': result.get('records_processed', 0),
                'errors': []
            }
            
        except Exception as e:
            # Handle failure
            execution_time = time.time() - start_time
            pipeline.status = PipelineStatus.FAILED
            pipeline.failure_count += 1
            
            error_msg = f"Pipeline {pipeline.id} failed: {str(e)}"
            self.logger.error(error_msg, exc_info=True)
            
            if self.metrics:
                self.metrics.increment_counter('pipeline_executions_failed')
            
            if self.alerts:
                self.alerts.send_alert(
                    severity='error',
                    message=error_msg,
                    pipeline_id=pipeline.id
                )
            
            return {
                'status': 'failed',
                'execution_time': execution_time,
                'error': str(e),
                'records_processed': 0
            }
        
        finally:
            # Clean up active execution
            with self._lock:
                if pipeline.id in self.active_executions:
                    del self.active_executions[pipeline.id]
    
    def _run_pipeline_stages(self, pipeline: Pipeline, context: ExecutionContext) -> Dict[str, Any]:
        """Execute all stages of a pipeline."""
        total_records = 0
        
        # Extract data from source
        if not pipeline.source:
            raise ValueError("Pipeline must have a source")
        
        self.logger.debug(f"Extracting data from {type(pipeline.source).__name__}")
        data_iterator = pipeline.source.read(context)
        
        # Process data through transformation stages
        for processor in pipeline.processors:
            self.logger.debug(f"Processing data with {type(processor).__name__}")
            data_iterator = processor.process(data_iterator, context)
        
        # Validate data quality if validator is configured
        if pipeline.validator:
            self.logger.debug("Validating data quality")
            data_iterator = pipeline.validator.validate_stream(data_iterator, context)
        
        # Load data to sink
        if not pipeline.sink:
            raise ValueError("Pipeline must have a sink")
        
        self.logger.debug(f"Loading data to {type(pipeline.sink).__name__}")
        records_written = pipeline.sink.write(data_iterator, context)
        
        total_records += records_written
        
        return {
            'records_processed': total_records
        }
    
    def _stop_all_pipelines(self) -> None:
        """Stop all running pipelines."""
        running_pipelines = list(self.active_executions.keys())
        for pipeline_id in running_pipelines:
            try:
                self.stop_pipeline(pipeline_id)
            except Exception as e:
                self.logger.error(f"Error stopping pipeline {pipeline_id}: {e}")
    
    def _heartbeat_loop(self) -> None:
        """Background heartbeat loop for health monitoring."""
        while not self._shutdown_event.is_set():
            try:
                if self.metrics:
                    # Record engine health metrics
                    self.metrics.set_gauge('engine_active_pipelines', len(self.active_executions))
                    self.metrics.set_gauge('engine_registered_pipelines', len(self.pipelines))
                    
                time.sleep(self.config.heartbeat_interval)
                
            except Exception as e:
                self.logger.error(f"Error in heartbeat loop: {e}")
                time.sleep(5)  # Brief pause before retry