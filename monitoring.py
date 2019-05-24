#!/usr/bin/env python3
# Basic monitoring and logging
# Need better observability into what's happening

import logging
import time
import json
from datetime import datetime
from pathlib import Path

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('dataflow.log'),
        logging.StreamHandler()
    ]
)

logger = logging.getLogger('dataflow.monitoring')

class PipelineMetrics:
    """Simple metrics collection"""
    
    def __init__(self, metrics_file='metrics.json'):
        self.metrics_file = metrics_file
        self.metrics = self._load_metrics()
    
    def _load_metrics(self):
        """Load existing metrics or create empty"""
        if Path(self.metrics_file).exists():
            with open(self.metrics_file, 'r') as f:
                return json.load(f)
        return {'pipelines': {}, 'system': {}}
    
    def _save_metrics(self):
        """Save metrics to file"""
        with open(self.metrics_file, 'w') as f:
            json.dump(self.metrics, f, indent=2, default=str)
    
    def record_pipeline_start(self, pipeline_name):
        """Record pipeline start"""
        if pipeline_name not in self.metrics['pipelines']:
            self.metrics['pipelines'][pipeline_name] = {
                'runs': 0,
                'successes': 0, 
                'failures': 0,
                'total_runtime': 0,
                'last_run': None
            }
        
        self.metrics['pipelines'][pipeline_name]['runs'] += 1
        self.metrics['pipelines'][pipeline_name]['last_run'] = datetime.now()
        self.metrics['pipelines'][pipeline_name]['start_time'] = time.time()
        
        logger.info(f"Pipeline {pipeline_name} started")
        self._save_metrics()
    
    def record_pipeline_success(self, pipeline_name):
        """Record successful pipeline completion"""
        if pipeline_name in self.metrics['pipelines']:
            pipeline_metrics = self.metrics['pipelines'][pipeline_name]
            pipeline_metrics['successes'] += 1
            
            # Calculate runtime
            if 'start_time' in pipeline_metrics:
                runtime = time.time() - pipeline_metrics['start_time']
                pipeline_metrics['total_runtime'] += runtime
                del pipeline_metrics['start_time']
                
                logger.info(f"Pipeline {pipeline_name} completed successfully in {runtime:.2f}s")
            
            self._save_metrics()
    
    def record_pipeline_failure(self, pipeline_name, error=None):
        """Record pipeline failure"""
        if pipeline_name in self.metrics['pipelines']:
            self.metrics['pipelines'][pipeline_name]['failures'] += 1
            
            # Calculate runtime even for failures
            if 'start_time' in self.metrics['pipelines'][pipeline_name]:
                runtime = time.time() - self.metrics['pipelines'][pipeline_name]['start_time']
                del self.metrics['pipelines'][pipeline_name]['start_time']
            
            logger.error(f"Pipeline {pipeline_name} failed: {error}")
            self._save_metrics()
    
    def get_pipeline_stats(self, pipeline_name):
        """Get stats for a specific pipeline"""
        return self.metrics['pipelines'].get(pipeline_name, {})
    
    def get_all_stats(self):
        """Get all metrics"""
        return self.metrics

# Global metrics instance
metrics = PipelineMetrics()

# Example usage
if __name__ == "__main__":
    # Test metrics
    metrics.record_pipeline_start("test_pipeline")
    time.sleep(1)  # Simulate work
    metrics.record_pipeline_success("test_pipeline")
    
    print("Pipeline stats:")
    print(json.dumps(metrics.get_pipeline_stats("test_pipeline"), indent=2, default=str))