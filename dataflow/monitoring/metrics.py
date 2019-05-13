"""
DataFlow Metrics Collection

Metrics collection system compatible with Prometheus and other monitoring
systems. Provides counters, gauges, histograms, and custom metrics.
"""

import time
import threading
from abc import ABC, abstractmethod
from typing import Dict, Any, List, Optional, Callable
from dataclasses import dataclass, field
from enum import Enum
import logging

try:
    from prometheus_client import Counter as PrometheusCounter
    from prometheus_client import Gauge as PrometheusGauge  
    from prometheus_client import Histogram as PrometheusHistogram
    from prometheus_client import CollectorRegistry, generate_latest
    PROMETHEUS_AVAILABLE = True
except ImportError:
    PROMETHEUS_AVAILABLE = False


class MetricType(Enum):
    """Types of metrics."""
    COUNTER = "counter"
    GAUGE = "gauge"
    HISTOGRAM = "histogram"
    SUMMARY = "summary"


@dataclass
class MetricConfig:
    """Configuration for metrics collection."""
    # Collection settings
    collection_interval: int = 15  # seconds
    enable_prometheus: bool = True
    prometheus_port: int = 8000
    
    # Retention
    max_metrics_age: int = 3600  # seconds
    max_metrics_count: int = 10000
    
    # Labels
    default_labels: Dict[str, str] = field(default_factory=dict)
    
    # Export settings
    export_to_file: bool = False
    export_file_path: str = "/tmp/dataflow_metrics.json"


class Metric(ABC):
    """Abstract base class for metrics."""
    
    def __init__(self, name: str, description: str, labels: Optional[List[str]] = None):
        self.name = name
        self.description = description
        self.labels = labels or []
        self.created_at = time.time()
        self._lock = threading.Lock()
    
    @abstractmethod
    def collect(self) -> Dict[str, Any]:
        """Collect current metric values."""
        pass
    
    @abstractmethod
    def reset(self) -> None:
        """Reset metric values."""
        pass


class Counter(Metric):
    """Counter metric that only increases."""
    
    def __init__(self, name: str, description: str, labels: Optional[List[str]] = None):
        super().__init__(name, description, labels)
        self._value = 0.0
        self._labeled_values: Dict[str, float] = {}
    
    def inc(self, amount: float = 1.0, labels: Optional[Dict[str, str]] = None) -> None:
        """Increment counter by amount."""
        with self._lock:
            if labels:
                label_key = self._make_label_key(labels)
                self._labeled_values[label_key] = self._labeled_values.get(label_key, 0) + amount
            else:
                self._value += amount
    
    def get_value(self, labels: Optional[Dict[str, str]] = None) -> float:
        """Get current counter value."""
        with self._lock:
            if labels:
                label_key = self._make_label_key(labels)
                return self._labeled_values.get(label_key, 0.0)
            return self._value
    
    def collect(self) -> Dict[str, Any]:
        """Collect counter values."""
        with self._lock:
            return {
                'type': 'counter',
                'value': self._value,
                'labeled_values': dict(self._labeled_values),
                'timestamp': time.time()
            }
    
    def reset(self) -> None:
        """Reset counter to zero."""
        with self._lock:
            self._value = 0.0
            self._labeled_values.clear()
    
    def _make_label_key(self, labels: Dict[str, str]) -> str:
        """Create string key from labels dict."""
        return ','.join(f"{k}={v}" for k, v in sorted(labels.items()))


class Gauge(Metric):
    """Gauge metric that can increase and decrease."""
    
    def __init__(self, name: str, description: str, labels: Optional[List[str]] = None):
        super().__init__(name, description, labels)
        self._value = 0.0
        self._labeled_values: Dict[str, float] = {}
    
    def set(self, value: float, labels: Optional[Dict[str, str]] = None) -> None:
        """Set gauge value."""
        with self._lock:
            if labels:
                label_key = self._make_label_key(labels)
                self._labeled_values[label_key] = value
            else:
                self._value = value
    
    def inc(self, amount: float = 1.0, labels: Optional[Dict[str, str]] = None) -> None:
        """Increment gauge value."""
        with self._lock:
            if labels:
                label_key = self._make_label_key(labels)
                self._labeled_values[label_key] = self._labeled_values.get(label_key, 0) + amount
            else:
                self._value += amount
    
    def dec(self, amount: float = 1.0, labels: Optional[Dict[str, str]] = None) -> None:
        """Decrement gauge value."""
        self.inc(-amount, labels)
    
    def get_value(self, labels: Optional[Dict[str, str]] = None) -> float:
        """Get current gauge value."""
        with self._lock:
            if labels:
                label_key = self._make_label_key(labels)
                return self._labeled_values.get(label_key, 0.0)
            return self._value
    
    def collect(self) -> Dict[str, Any]:
        """Collect gauge values."""
        with self._lock:
            return {
                'type': 'gauge',
                'value': self._value,
                'labeled_values': dict(self._labeled_values),
                'timestamp': time.time()
            }
    
    def reset(self) -> None:
        """Reset gauge to zero."""
        with self._lock:
            self._value = 0.0
            self._labeled_values.clear()
    
    def _make_label_key(self, labels: Dict[str, str]) -> str:
        """Create string key from labels dict."""
        return ','.join(f"{k}={v}" for k, v in sorted(labels.items()))


class Histogram(Metric):
    """Histogram metric for measuring distributions."""
    
    DEFAULT_BUCKETS = [0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 7.5, 10.0, float('inf')]
    
    def __init__(self, name: str, description: str, buckets: Optional[List[float]] = None, labels: Optional[List[str]] = None):
        super().__init__(name, description, labels)
        self.buckets = buckets or self.DEFAULT_BUCKETS
        self._buckets_count: Dict[float, int] = {bucket: 0 for bucket in self.buckets}
        self._count = 0
        self._sum = 0.0
        self._labeled_data: Dict[str, Dict[str, Any]] = {}
    
    def observe(self, value: float, labels: Optional[Dict[str, str]] = None) -> None:
        """Observe a value in the histogram."""
        with self._lock:
            if labels:
                label_key = self._make_label_key(labels)
                if label_key not in self._labeled_data:
                    self._labeled_data[label_key] = {
                        'buckets': {bucket: 0 for bucket in self.buckets},
                        'count': 0,
                        'sum': 0.0
                    }
                
                data = self._labeled_data[label_key]
                data['count'] += 1
                data['sum'] += value
                
                for bucket in self.buckets:
                    if value <= bucket:
                        data['buckets'][bucket] += 1
            else:
                self._count += 1
                self._sum += value
                
                for bucket in self.buckets:
                    if value <= bucket:
                        self._buckets_count[bucket] += 1
    
    def get_count(self, labels: Optional[Dict[str, str]] = None) -> int:
        """Get total count of observations."""
        with self._lock:
            if labels:
                label_key = self._make_label_key(labels)
                return self._labeled_data.get(label_key, {}).get('count', 0)
            return self._count
    
    def get_sum(self, labels: Optional[Dict[str, str]] = None) -> float:
        """Get sum of all observations."""
        with self._lock:
            if labels:
                label_key = self._make_label_key(labels)
                return self._labeled_data.get(label_key, {}).get('sum', 0.0)
            return self._sum
    
    def get_average(self, labels: Optional[Dict[str, str]] = None) -> float:
        """Get average of observations."""
        count = self.get_count(labels)
        if count == 0:
            return 0.0
        return self.get_sum(labels) / count
    
    def collect(self) -> Dict[str, Any]:
        """Collect histogram values."""
        with self._lock:
            return {
                'type': 'histogram',
                'buckets': dict(self._buckets_count),
                'count': self._count,
                'sum': self._sum,
                'labeled_data': {k: dict(v) for k, v in self._labeled_data.items()},
                'timestamp': time.time()
            }
    
    def reset(self) -> None:
        """Reset histogram."""
        with self._lock:
            self._buckets_count = {bucket: 0 for bucket in self.buckets}
            self._count = 0
            self._sum = 0.0
            self._labeled_data.clear()
    
    def _make_label_key(self, labels: Dict[str, str]) -> str:
        """Create string key from labels dict."""
        return ','.join(f"{k}={v}" for k, v in sorted(labels.items()))


class MetricsCollector:
    """Main metrics collection and management system."""
    
    def __init__(self, config: Optional[MetricConfig] = None):
        self.config = config or MetricConfig()
        self.metrics: Dict[str, Metric] = {}
        self.prometheus_registry = None
        self.prometheus_metrics: Dict[str, Any] = {}
        
        self._running = False
        self._collection_thread: Optional[threading.Thread] = None
        self._lock = threading.Lock()
        
        self.logger = logging.getLogger(__name__)
        
        # Initialize Prometheus if available
        if PROMETHEUS_AVAILABLE and self.config.enable_prometheus:
            self._init_prometheus()
    
    def _init_prometheus(self):
        """Initialize Prometheus integration."""
        try:
            self.prometheus_registry = CollectorRegistry()
            self.logger.info("Prometheus integration initialized")
        except Exception as e:
            self.logger.error(f"Failed to initialize Prometheus: {e}")
    
    def start(self) -> None:
        """Start metrics collection."""
        if self._running:
            return
        
        self._running = True
        
        # Start collection thread
        self._collection_thread = threading.Thread(target=self._collection_loop, daemon=True)
        self._collection_thread.start()
        
        self.logger.info("Metrics collection started")
    
    def stop(self) -> None:
        """Stop metrics collection."""
        if not self._running:
            return
        
        self._running = False
        
        if self._collection_thread:
            self._collection_thread.join(timeout=5)
        
        self.logger.info("Metrics collection stopped")
    
    def create_counter(self, name: str, description: str, labels: Optional[List[str]] = None) -> Counter:
        """Create a counter metric."""
        with self._lock:
            if name in self.metrics:
                raise ValueError(f"Metric {name} already exists")
            
            counter = Counter(name, description, labels)
            self.metrics[name] = counter
            
            # Create Prometheus counter if available
            if self.prometheus_registry and PROMETHEUS_AVAILABLE:
                prom_counter = PrometheusCounter(
                    name, description, labelnames=labels or [], registry=self.prometheus_registry
                )
                self.prometheus_metrics[name] = prom_counter
            
            self.logger.debug(f"Created counter metric: {name}")
            return counter
    
    def create_gauge(self, name: str, description: str, labels: Optional[List[str]] = None) -> Gauge:
        """Create a gauge metric."""
        with self._lock:
            if name in self.metrics:
                raise ValueError(f"Metric {name} already exists")
            
            gauge = Gauge(name, description, labels)
            self.metrics[name] = gauge
            
            # Create Prometheus gauge if available
            if self.prometheus_registry and PROMETHEUS_AVAILABLE:
                prom_gauge = PrometheusGauge(
                    name, description, labelnames=labels or [], registry=self.prometheus_registry
                )
                self.prometheus_metrics[name] = prom_gauge
            
            self.logger.debug(f"Created gauge metric: {name}")
            return gauge
    
    def create_histogram(self, name: str, description: str, buckets: Optional[List[float]] = None, labels: Optional[List[str]] = None) -> Histogram:
        """Create a histogram metric."""
        with self._lock:
            if name in self.metrics:
                raise ValueError(f"Metric {name} already exists")
            
            histogram = Histogram(name, description, buckets, labels)
            self.metrics[name] = histogram
            
            # Create Prometheus histogram if available
            if self.prometheus_registry and PROMETHEUS_AVAILABLE:
                prom_histogram = PrometheusHistogram(
                    name, description, buckets=buckets, labelnames=labels or [], registry=self.prometheus_registry
                )
                self.prometheus_metrics[name] = prom_histogram
            
            self.logger.debug(f"Created histogram metric: {name}")
            return histogram
    
    def get_metric(self, name: str) -> Optional[Metric]:
        """Get metric by name."""
        return self.metrics.get(name)
    
    def increment_counter(self, name: str, amount: float = 1.0, labels: Optional[Dict[str, str]] = None) -> None:
        """Increment a counter metric."""
        metric = self.get_metric(name)
        if isinstance(metric, Counter):
            metric.inc(amount, labels)
            
            # Update Prometheus metric
            if name in self.prometheus_metrics:
                prom_metric = self.prometheus_metrics[name]
                if labels:
                    prom_metric.labels(**labels).inc(amount)
                else:
                    prom_metric.inc(amount)
    
    def set_gauge(self, name: str, value: float, labels: Optional[Dict[str, str]] = None) -> None:
        """Set a gauge metric value."""
        metric = self.get_metric(name)
        if isinstance(metric, Gauge):
            metric.set(value, labels)
            
            # Update Prometheus metric
            if name in self.prometheus_metrics:
                prom_metric = self.prometheus_metrics[name]
                if labels:
                    prom_metric.labels(**labels).set(value)
                else:
                    prom_metric.set(value)
    
    def record_histogram(self, name: str, value: float, labels: Optional[Dict[str, str]] = None) -> None:
        """Record a value in a histogram metric."""
        metric = self.get_metric(name)
        if isinstance(metric, Histogram):
            metric.observe(value, labels)
            
            # Update Prometheus metric
            if name in self.prometheus_metrics:
                prom_metric = self.prometheus_metrics[name]
                if labels:
                    prom_metric.labels(**labels).observe(value)
                else:
                    prom_metric.observe(value)
    
    def collect_all_metrics(self) -> Dict[str, Dict[str, Any]]:
        """Collect all metrics data."""
        with self._lock:
            return {name: metric.collect() for name, metric in self.metrics.items()}
    
    def get_prometheus_metrics(self) -> str:
        """Get metrics in Prometheus format."""
        if not self.prometheus_registry:
            return ""
        
        return generate_latest(self.prometheus_registry).decode('utf-8')
    
    def reset_all_metrics(self) -> None:
        """Reset all metrics."""
        with self._lock:
            for metric in self.metrics.values():
                metric.reset()
            self.logger.info("All metrics reset")
    
    def _collection_loop(self):
        """Background collection loop."""
        while self._running:
            try:
                # Collect metrics and perform maintenance
                self._cleanup_old_metrics()
                
                # Export metrics if configured
                if self.config.export_to_file:
                    self._export_to_file()
                
                time.sleep(self.config.collection_interval)
                
            except Exception as e:
                self.logger.error(f"Error in metrics collection loop: {e}")
                time.sleep(5)  # Brief pause before retry
    
    def _cleanup_old_metrics(self):
        """Clean up old metric data."""
        current_time = time.time()
        max_age = self.config.max_metrics_age
        
        with self._lock:
            # Simple cleanup - in a real implementation would be more sophisticated
            if len(self.metrics) > self.config.max_metrics_count:
                # Remove oldest metrics
                oldest_metrics = sorted(
                    self.metrics.items(),
                    key=lambda x: x[1].created_at
                )[:len(self.metrics) - self.config.max_metrics_count]
                
                for name, _ in oldest_metrics:
                    del self.metrics[name]
                    if name in self.prometheus_metrics:
                        del self.prometheus_metrics[name]
    
    def _export_to_file(self):
        """Export metrics to file."""
        try:
            import json
            metrics_data = {
                'timestamp': time.time(),
                'metrics': self.collect_all_metrics()
            }
            
            with open(self.config.export_file_path, 'w') as f:
                json.dump(metrics_data, f, indent=2)
                
        except Exception as e:
            self.logger.error(f"Failed to export metrics to file: {e}")


# Global metrics collector instance
global_metrics = MetricsCollector()

# Convenience functions
def create_counter(name: str, description: str, labels: Optional[List[str]] = None) -> Counter:
    """Create counter using global collector."""
    return global_metrics.create_counter(name, description, labels)

def create_gauge(name: str, description: str, labels: Optional[List[str]] = None) -> Gauge:
    """Create gauge using global collector."""
    return global_metrics.create_gauge(name, description, labels)

def create_histogram(name: str, description: str, buckets: Optional[List[float]] = None, labels: Optional[List[str]] = None) -> Histogram:
    """Create histogram using global collector."""
    return global_metrics.create_histogram(name, description, buckets, labels)

def increment_counter(name: str, amount: float = 1.0, labels: Optional[Dict[str, str]] = None) -> None:
    """Increment counter using global collector."""
    global_metrics.increment_counter(name, amount, labels)

def set_gauge(name: str, value: float, labels: Optional[Dict[str, str]] = None) -> None:
    """Set gauge using global collector."""  
    global_metrics.set_gauge(name, value, labels)

def record_histogram(name: str, value: float, labels: Optional[Dict[str, str]] = None) -> None:
    """Record histogram using global collector."""
    global_metrics.record_histogram(name, value, labels)