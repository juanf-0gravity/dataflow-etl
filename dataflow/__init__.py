"""
DataFlow - Enterprise Data Pipeline Platform

A comprehensive, scalable data pipeline platform designed for modern enterprises.
Supports both real-time streaming and batch ETL workloads with advanced data
quality monitoring, lineage tracking, and operational visibility.
"""

__version__ = '1.2.1'
__author__ = 'DataFlow Team'
__email__ = 'team@dataflow.io'
__license__ = 'Apache 2.0'

from dataflow.core.pipeline import Pipeline
from dataflow.core.engine import ETLEngine
from dataflow.connectors.base import Connector, Source, Sink
from dataflow.processors.base import Processor, Transformer
from dataflow.quality.validator import Validator, ValidationRule

# Core exports for easy imports
__all__ = [
    'Pipeline',
    'ETLEngine', 
    'Connector',
    'Source',
    'Sink',
    'Processor',
    'Transformer',
    'Validator',
    'ValidationRule',
]

# Version tuple for programmatic access
VERSION = tuple(map(int, __version__.split('.')))

def get_version():
    """Get the current version string."""
    return __version__

def get_build_info():
    """Get build information."""
    import platform
    import sys
    
    return {
        'version': __version__,
        'python_version': sys.version,
        'platform': platform.platform(),
        'architecture': platform.architecture(),
    }