#!/usr/bin/env python3
"""
DataFlow CLI - Command Line Interface

Main CLI entry point providing commands for pipeline management,
deployment, monitoring, and administration.
"""

import os
import sys
import json
import yaml
from pathlib import Path
from typing import Optional, Dict, Any

import click
from tabulate import tabulate
from colorama import init as colorama_init, Fore, Style

from dataflow import __version__
from dataflow.core.engine import ETLEngine, EngineConfig
from dataflow.core.pipeline import Pipeline, PipelineBuilder


# Initialize colorama for cross-platform colored output
colorama_init()


def print_success(message: str):
    """Print success message in green."""
    click.echo(f"{Fore.GREEN}✓ {message}{Style.RESET_ALL}")


def print_error(message: str):
    """Print error message in red."""
    click.echo(f"{Fore.RED}✗ {message}{Style.RESET_ALL}", err=True)


def print_warning(message: str):
    """Print warning message in yellow."""
    click.echo(f"{Fore.YELLOW}⚠ {message}{Style.RESET_ALL}")


def print_info(message: str):
    """Print info message in blue."""
    click.echo(f"{Fore.BLUE}ℹ {message}{Style.RESET_ALL}")


def load_config(config_path: str) -> Dict[str, Any]:
    """Load configuration from file."""
    try:
        with open(config_path, 'r') as f:
            if config_path.endswith('.yml') or config_path.endswith('.yaml'):
                return yaml.safe_load(f)
            else:
                return json.load(f)
    except Exception as e:
        print_error(f"Failed to load config from {config_path}: {e}")
        sys.exit(1)


@click.group()
@click.version_option(version=__version__)
@click.option('--config', '-c', default='dataflow.yml', help='Configuration file path')
@click.option('--verbose', '-v', is_flag=True, help='Enable verbose output')
@click.pass_context
def cli(ctx, config: str, verbose: bool):
    """
    DataFlow - Enterprise Data Pipeline Platform
    
    Manage data pipelines, connectors, and ETL workflows from the command line.
    """
    ctx.ensure_object(dict)
    ctx.obj['config_path'] = config
    ctx.obj['verbose'] = verbose
    
    # Load configuration if file exists
    if os.path.exists(config):
        ctx.obj['config'] = load_config(config)
    else:
        ctx.obj['config'] = {}


@cli.command()
@click.option('--env', default='development', help='Environment (development/production)')
@click.option('--with-examples', is_flag=True, help='Include example pipelines')
@click.pass_context
def init(ctx, env: str, with_examples: bool):
    """Initialize a new DataFlow project."""
    print_info(f"Initializing DataFlow project in {os.getcwd()}")
    
    # Create directory structure
    directories = [
        'pipelines',
        'config',
        'data',
        'logs',
        'scripts',
        'templates'
    ]
    
    for directory in directories:
        os.makedirs(directory, exist_ok=True)
        print_success(f"Created directory: {directory}/")
    
    # Create default configuration
    config_content = {
        'engine': {
            'parallelism': 4,
            'checkpoint_interval': '5m',
            'max_concurrent_pipelines': 10
        },
        'storage': {
            'metadata_db': 'postgresql://localhost/dataflow_meta',
            'cache': 'redis://localhost:6379'
        },
        'monitoring': {
            'prometheus': {
                'enabled': True,
                'port': 9090
            },
            'logging': {
                'level': 'INFO' if env == 'production' else 'DEBUG',
                'format': 'json' if env == 'production' else 'text'
            }
        }
    }
    
    config_file = f'config/{env}.yml'
    with open(config_file, 'w') as f:
        yaml.dump(config_content, f, default_flow_style=False)
    print_success(f"Created configuration: {config_file}")
    
    # Create main config symlink
    if not os.path.exists('dataflow.yml'):
        os.symlink(config_file, 'dataflow.yml')
        print_success("Created dataflow.yml -> config/{env}.yml")
    
    # Create example pipeline if requested
    if with_examples:
        example_pipeline = """# Example DataFlow Pipeline
from dataflow import Pipeline
from dataflow.connectors import PostgreSQLSource, S3Sink
from dataflow.quality import Validator

# Create pipeline
pipeline = Pipeline("user_events_example")

# Configure source
source = PostgreSQLSource(
    connection_string="postgresql://user:pass@localhost/prod",
    query="SELECT * FROM user_events WHERE created_at > '{last_run}'"
)

# Configure data quality validation
validator = Validator()
validator.add_rule("user_id", "not_null")
validator.add_rule("event_type", "in", ["click", "view", "purchase"])

# Configure sink
sink = S3Sink(
    bucket="company-data-lake",
    prefix="events/year={year}/month={month}/day={day}",
    format="parquet"
)

# Build pipeline
pipeline.source(source)
pipeline.validate(validator)
pipeline.sink(sink)
pipeline.schedule("0 * * * *")  # Every hour

# Save pipeline
pipeline.save()
"""
        with open('pipelines/example_pipeline.py', 'w') as f:
            f.write(example_pipeline)
        print_success("Created example pipeline: pipelines/example_pipeline.py")
    
    print_success("DataFlow project initialized successfully!")
    print_info("Next steps:")
    print("  1. Configure your data sources in config/")
    print("  2. Create pipelines in pipelines/")
    print("  3. Run 'dataflow server' to start the platform")


@cli.command()
@click.option('--host', default='0.0.0.0', help='Host to bind to')
@click.option('--port', default=8000, help='Port to bind to')
@click.option('--workers', default=4, help='Number of worker processes')
@click.pass_context
def server(ctx, host: str, port: int, workers: int):
    """Start the DataFlow server."""
    from dataflow.api.server import create_app
    
    config = ctx.obj.get('config', {})
    
    print_info(f"Starting DataFlow server on {host}:{port}")
    print_info(f"Using configuration: {ctx.obj['config_path']}")
    
    try:
        app = create_app(config)
        app.run(host=host, port=port, debug=config.get('debug', False))
    except Exception as e:
        print_error(f"Failed to start server: {e}")
        sys.exit(1)


@cli.group()
def pipeline():
    """Pipeline management commands."""
    pass


@pipeline.command('list')
@click.option('--status', help='Filter by status')
@click.option('--format', 'output_format', default='table', type=click.Choice(['table', 'json', 'yaml']))
@click.pass_context
def list_pipelines(ctx, status: Optional[str], output_format: str):
    """List all pipelines."""
    # In a real implementation, this would connect to the DataFlow API
    # For now, we'll show a mock response
    
    pipelines = [
        {
            'id': 'user_events_etl',
            'name': 'User Events ETL',
            'status': 'running',
            'last_run': '2019-05-15T10:30:00Z',
            'success_rate': 98.5
        },
        {
            'id': 'customer_sync',
            'name': 'Customer Data Sync', 
            'status': 'scheduled',
            'last_run': '2019-05-15T09:00:00Z',
            'success_rate': 100.0
        },
        {
            'id': 'analytics_pipeline',
            'name': 'Analytics Processing',
            'status': 'failed',
            'last_run': '2019-05-15T08:45:00Z',
            'success_rate': 95.2
        }
    ]
    
    # Filter by status if specified
    if status:
        pipelines = [p for p in pipelines if p['status'] == status]
    
    if output_format == 'json':
        click.echo(json.dumps(pipelines, indent=2))
    elif output_format == 'yaml':
        click.echo(yaml.dump(pipelines, default_flow_style=False))
    else:
        # Table format
        headers = ['ID', 'Name', 'Status', 'Last Run', 'Success Rate']
        rows = [
            [p['id'], p['name'], p['status'], p['last_run'], f"{p['success_rate']}%"]
            for p in pipelines
        ]
        click.echo(tabulate(rows, headers=headers, tablefmt='grid'))


@pipeline.command('show')
@click.argument('pipeline_id')
@click.option('--format', 'output_format', default='table', type=click.Choice(['table', 'json', 'yaml']))
@click.pass_context
def show_pipeline(ctx, pipeline_id: str, output_format: str):
    """Show detailed information about a pipeline."""
    # Mock pipeline details
    pipeline_details = {
        'id': pipeline_id,
        'name': 'User Events ETL',
        'description': 'Process user events for analytics',
        'status': 'running',
        'created_at': '2019-05-01T10:00:00Z',
        'updated_at': '2019-05-15T10:30:00Z',
        'schedule': '0 * * * *',
        'source': {
            'type': 'postgresql',
            'host': 'db.example.com',
            'database': 'production'
        },
        'sink': {
            'type': 's3',
            'bucket': 'company-data-lake',
            'prefix': 'events/'
        },
        'metrics': {
            'total_runs': 350,
            'successful_runs': 345,
            'failed_runs': 5,
            'avg_runtime': '2m 30s',
            'last_success': '2019-05-15T10:30:00Z'
        }
    }
    
    if output_format == 'json':
        click.echo(json.dumps(pipeline_details, indent=2))
    elif output_format == 'yaml':
        click.echo(yaml.dump(pipeline_details, default_flow_style=False))
    else:
        # Table format
        click.echo(f"\n{Fore.CYAN}Pipeline: {pipeline_details['name']}{Style.RESET_ALL}")
        click.echo(f"ID: {pipeline_details['id']}")
        click.echo(f"Status: {pipeline_details['status']}")
        click.echo(f"Schedule: {pipeline_details['schedule']}")
        click.echo(f"Created: {pipeline_details['created_at']}")
        click.echo(f"Updated: {pipeline_details['updated_at']}")
        
        click.echo(f"\n{Fore.CYAN}Source Configuration:{Style.RESET_ALL}")
        for key, value in pipeline_details['source'].items():
            click.echo(f"  {key}: {value}")
        
        click.echo(f"\n{Fore.CYAN}Sink Configuration:{Style.RESET_ALL}")
        for key, value in pipeline_details['sink'].items():
            click.echo(f"  {key}: {value}")
        
        click.echo(f"\n{Fore.CYAN}Execution Metrics:{Style.RESET_ALL}")
        metrics = pipeline_details['metrics']
        click.echo(f"  Total Runs: {metrics['total_runs']}")
        click.echo(f"  Success Rate: {(metrics['successful_runs'] / metrics['total_runs'] * 100):.1f}%")
        click.echo(f"  Average Runtime: {metrics['avg_runtime']}")
        click.echo(f"  Last Success: {metrics['last_success']}")


@pipeline.command('run')
@click.argument('pipeline_id')
@click.option('--wait', is_flag=True, help='Wait for execution to complete')
@click.option('--params', help='JSON parameters to pass to pipeline')
@click.pass_context
def run_pipeline(ctx, pipeline_id: str, wait: bool, params: Optional[str]):
    """Run a pipeline manually."""
    print_info(f"Starting execution of pipeline: {pipeline_id}")
    
    if params:
        try:
            parsed_params = json.loads(params)
            print_info(f"Using parameters: {parsed_params}")
        except json.JSONDecodeError as e:
            print_error(f"Invalid JSON parameters: {e}")
            sys.exit(1)
    
    # In a real implementation, this would trigger pipeline execution via API
    import time
    import random
    
    print_info("Pipeline execution started...")
    
    if wait:
        # Simulate pipeline execution
        stages = ["Extracting data", "Validating quality", "Transforming", "Loading to sink"]
        
        for stage in stages:
            print_info(f"{stage}...")
            time.sleep(random.uniform(1, 3))  # Simulate work
        
        success = random.choice([True, True, True, False])  # 75% success rate
        
        if success:
            print_success(f"Pipeline {pipeline_id} completed successfully!")
            print_info("Execution summary:")
            print(f"  Records processed: {random.randint(10000, 100000)}")
            print(f"  Execution time: {random.randint(30, 300)}s")
            print(f"  Data quality: {random.uniform(95, 100):.1f}%")
        else:
            print_error(f"Pipeline {pipeline_id} failed!")
            print("  Error: Connection timeout to source database")
            print("  Check logs for more details: dataflow logs {pipeline_id}")
            sys.exit(1)
    else:
        execution_id = f"exec_{random.randint(10000, 99999)}"
        print_success(f"Pipeline execution started with ID: {execution_id}")
        print_info("Use 'dataflow pipeline status {execution_id}' to check progress")


@pipeline.command('stop')
@click.argument('pipeline_id')
@click.option('--force', is_flag=True, help='Force stop without graceful shutdown')
@click.pass_context
def stop_pipeline(ctx, pipeline_id: str, force: bool):
    """Stop a running pipeline."""
    action = "force stopping" if force else "stopping"
    print_info(f"Gracefully {action} pipeline: {pipeline_id}")
    
    # In a real implementation, this would call the API to stop the pipeline
    print_success(f"Pipeline {pipeline_id} stopped successfully")


@cli.group()
def connector():
    """Connector management commands."""
    pass


@connector.command('list')
@click.option('--type', 'connector_type', help='Filter by connector type')
@click.pass_context
def list_connectors(ctx, connector_type: Optional[str]):
    """List available connectors."""
    connectors = [
        {'name': 'PostgreSQL', 'type': 'database', 'version': '1.0.0', 'status': 'available'},
        {'name': 'MySQL', 'type': 'database', 'version': '1.0.0', 'status': 'available'},
        {'name': 'MongoDB', 'type': 'database', 'version': '0.9.0', 'status': 'beta'},
        {'name': 'Apache Kafka', 'type': 'messaging', 'version': '1.1.0', 'status': 'available'},
        {'name': 'Amazon S3', 'type': 'storage', 'version': '1.0.0', 'status': 'available'},
        {'name': 'Google Cloud Storage', 'type': 'storage', 'version': '0.8.0', 'status': 'beta'},
        {'name': 'REST API', 'type': 'api', 'version': '1.0.0', 'status': 'available'},
        {'name': 'CSV Files', 'type': 'file', 'version': '1.0.0', 'status': 'available'},
        {'name': 'Parquet Files', 'type': 'file', 'version': '1.0.0', 'status': 'available'},
    ]
    
    if connector_type:
        connectors = [c for c in connectors if c['type'] == connector_type]
    
    headers = ['Name', 'Type', 'Version', 'Status']
    rows = [[c['name'], c['type'], c['version'], c['status']] for c in connectors]
    
    click.echo(tabulate(rows, headers=headers, tablefmt='grid'))


@connector.command('test')
@click.argument('connector_name')
@click.option('--config-file', help='Configuration file for connector')
@click.pass_context
def test_connector(ctx, connector_name: str, config_file: Optional[str]):
    """Test connectivity for a connector."""
    print_info(f"Testing connector: {connector_name}")
    
    if config_file and os.path.exists(config_file):
        config = load_config(config_file)
        print_info(f"Using configuration from: {config_file}")
    else:
        print_warning("No configuration file provided, using defaults")
        config = {}
    
    # Simulate connection test
    import time
    time.sleep(1)
    
    # Mock success/failure
    import random
    success = random.choice([True, True, False])  # 66% success rate
    
    if success:
        print_success(f"Connection to {connector_name} successful!")
        print_info("Connection details:")
        print("  Latency: 45ms")
        print("  Authentication: OK")
        print("  Permissions: Read/Write")
    else:
        print_error(f"Connection to {connector_name} failed!")
        print("  Error: Authentication failed")
        print("  Check your credentials and try again")
        sys.exit(1)


@cli.command()
@click.option('--format', 'output_format', default='table', type=click.Choice(['table', 'json']))
@click.pass_context
def status(ctx, output_format: str):
    """Show DataFlow system status."""
    # Mock system status
    system_status = {
        'engine': {
            'status': 'running',
            'uptime': '5d 12h 30m',
            'version': __version__,
            'active_pipelines': 3,
            'queued_jobs': 7
        },
        'database': {
            'status': 'connected',
            'host': 'localhost:5432',
            'connections': 15,
            'pool_usage': '60%'
        },
        'cache': {
            'status': 'connected',
            'host': 'localhost:6379',
            'memory_usage': '45%',
            'hit_rate': '94.2%'
        },
        'monitoring': {
            'prometheus': 'running',
            'grafana': 'running',
            'alerts': 0
        }
    }
    
    if output_format == 'json':
        click.echo(json.dumps(system_status, indent=2))
    else:
        click.echo(f"\n{Fore.CYAN}DataFlow System Status{Style.RESET_ALL}")
        
        engine = system_status['engine']
        status_color = Fore.GREEN if engine['status'] == 'running' else Fore.RED
        click.echo(f"Engine: {status_color}{engine['status']}{Style.RESET_ALL}")
        click.echo(f"Version: {engine['version']}")
        click.echo(f"Uptime: {engine['uptime']}")
        click.echo(f"Active Pipelines: {engine['active_pipelines']}")
        click.echo(f"Queued Jobs: {engine['queued_jobs']}")
        
        click.echo(f"\n{Fore.CYAN}Database{Style.RESET_ALL}")
        db = system_status['database']
        click.echo(f"Status: {Fore.GREEN}{db['status']}{Style.RESET_ALL}")
        click.echo(f"Host: {db['host']}")
        click.echo(f"Active Connections: {db['connections']}")
        click.echo(f"Pool Usage: {db['pool_usage']}")
        
        click.echo(f"\n{Fore.CYAN}Cache{Style.RESET_ALL}")
        cache = system_status['cache']
        click.echo(f"Status: {Fore.GREEN}{cache['status']}{Style.RESET_ALL}")
        click.echo(f"Host: {cache['host']}")
        click.echo(f"Memory Usage: {cache['memory_usage']}")
        click.echo(f"Hit Rate: {cache['hit_rate']}")
        
        click.echo(f"\n{Fore.CYAN}Monitoring{Style.RESET_ALL}")
        monitoring = system_status['monitoring']
        click.echo(f"Prometheus: {Fore.GREEN}{monitoring['prometheus']}{Style.RESET_ALL}")
        click.echo(f"Grafana: {Fore.GREEN}{monitoring['grafana']}{Style.RESET_ALL}")
        click.echo(f"Active Alerts: {monitoring['alerts']}")


@cli.command()
@click.argument('pipeline_id')
@click.option('--lines', '-n', default=100, help='Number of lines to show')
@click.option('--follow', '-f', is_flag=True, help='Follow log output')
@click.pass_context
def logs(ctx, pipeline_id: str, lines: int, follow: bool):
    """Show logs for a pipeline."""
    print_info(f"Showing logs for pipeline: {pipeline_id}")
    
    # Mock log entries
    log_entries = [
        "2019-05-15T10:30:15Z INFO [user_events_etl] Starting pipeline execution",
        "2019-05-15T10:30:16Z INFO [user_events_etl] Connecting to PostgreSQL source",
        "2019-05-15T10:30:17Z INFO [user_events_etl] Connected successfully, found 50,000 records",
        "2019-05-15T10:30:18Z INFO [user_events_etl] Starting data validation",
        "2019-05-15T10:30:20Z INFO [user_events_etl] Validation passed: 49,950 valid records",
        "2019-05-15T10:30:20Z WARN [user_events_etl] 50 records failed validation",
        "2019-05-15T10:30:21Z INFO [user_events_etl] Starting data transformation",
        "2019-05-15T10:30:25Z INFO [user_events_etl] Transformation complete",
        "2019-05-15T10:30:26Z INFO [user_events_etl] Writing to S3 sink: s3://company-data-lake/events/",
        "2019-05-15T10:30:35Z INFO [user_events_etl] Pipeline execution completed successfully"
    ]
    
    for entry in log_entries[-lines:]:
        # Color code log levels
        if "ERROR" in entry:
            click.echo(f"{Fore.RED}{entry}{Style.RESET_ALL}")
        elif "WARN" in entry:
            click.echo(f"{Fore.YELLOW}{entry}{Style.RESET_ALL}")
        elif "INFO" in entry:
            click.echo(entry)
        else:
            click.echo(f"{Fore.BLUE}{entry}{Style.RESET_ALL}")
    
    if follow:
        print_info("Following logs... Press Ctrl+C to stop")
        try:
            import time
            while True:
                time.sleep(2)
                # Mock new log entry
                click.echo("2019-05-15T10:32:00Z INFO [user_events_etl] Heartbeat - pipeline healthy")
        except KeyboardInterrupt:
            print_info("Stopped following logs")


if __name__ == '__main__':
    cli()