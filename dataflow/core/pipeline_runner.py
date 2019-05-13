#!/usr/bin/env python3
"""
New pipeline runner that uses YAML configs
Still figuring out the architecture but this is cleaner
"""

import yaml
import sys
from connectors import PostgresConnector, JSONWriter

def load_pipeline_config(config_file):
    with open(config_file, 'r') as f:
        return yaml.safe_load(f)

def run_pipeline_from_config(config_file):
    config = load_pipeline_config(config_file)
    
    # Very basic for now - only supports postgres -> json
    if config['source']['type'] != 'postgres':
        print(f"Source type {config['source']['type']} not supported yet")
        return
        
    if config['target']['type'] != 'json_file':
        print(f"Target type {config['target']['type']} not supported yet") 
        return
    
    # Execute pipeline
    source = PostgresConnector(config['source']['connection'])
    target = JSONWriter(config['target']['path'])
    
    data = source.execute_query(config['source']['query'])
    if data:
        target.write(data)
        print(f"Pipeline completed: {len(data)} records processed")
    else:
        print("Pipeline failed: no data returned")

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: python pipeline_runner.py <config.yaml>")
        sys.exit(1)
    
    run_pipeline_from_config(sys.argv[1])