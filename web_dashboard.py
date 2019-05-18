#!/usr/bin/env python3
# Simple web interface to see what's going on
# Flask app to monitor pipelines

from flask import Flask, render_template_string, jsonify
import os
import glob
import json
from datetime import datetime

app = Flask(__name__)

# Simple HTML template - should move to separate file later
DASHBOARD_TEMPLATE = """
<!DOCTYPE html>
<html>
<head>
    <title>DataFlow Dashboard</title>
    <style>
        body { font-family: Arial, sans-serif; margin: 20px; }
        .pipeline { border: 1px solid #ddd; padding: 15px; margin: 10px 0; }
        .status-running { background-color: #d4edda; }
        .status-failed { background-color: #f8d7da; }
        .status-completed { background-color: #d1ecf1; }
    </style>
</head>
<body>
    <h1>DataFlow Pipeline Dashboard</h1>
    
    <h2>Available Pipelines</h2>
    {% for pipeline in pipelines %}
    <div class="pipeline">
        <h3>{{ pipeline.name }}</h3>
        <p><strong>Status:</strong> {{ pipeline.status }}</p>
        <p><strong>Last Run:</strong> {{ pipeline.last_run or 'Never' }}</p>
        <p><strong>Config:</strong> {{ pipeline.config_file }}</p>
    </div>
    {% endfor %}
    
    <h2>Recent Logs</h2>
    <div style="background-color: #f8f9fa; padding: 15px; font-family: monospace;">
        {% for log in logs %}
        <div>{{ log }}</div>
        {% endfor %}
    </div>
    
    <p><em>Last updated: {{ now }}</em></p>
    
    <script>
        // Auto-refresh every 30 seconds
        setTimeout(function(){ location.reload(); }, 30000);
    </script>
</body>
</html>
"""

def get_pipeline_configs():
    """Get all YAML pipeline configs"""
    configs = glob.glob("*.yaml") + glob.glob("*.yml")
    pipelines = []
    
    for config in configs:
        pipeline = {
            'name': os.path.splitext(config)[0],
            'config_file': config,
            'status': 'Unknown',
            'last_run': None
        }
        pipelines.append(pipeline)
    
    return pipelines

def get_recent_logs():
    """Get recent log entries - very basic for now"""
    # TODO: implement proper logging
    return [
        f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} - Dashboard started",
        f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} - Found {len(get_pipeline_configs())} pipeline configs"
    ]

@app.route('/')
def dashboard():
    pipelines = get_pipeline_configs()
    logs = get_recent_logs()
    
    return render_template_string(DASHBOARD_TEMPLATE, 
                                 pipelines=pipelines,
                                 logs=logs,
                                 now=datetime.now().strftime('%Y-%m-%d %H:%M:%S'))

@app.route('/api/pipelines')
def api_pipelines():
    """JSON API for pipelines"""
    return jsonify(get_pipeline_configs())

if __name__ == '__main__':
    print("Starting DataFlow Dashboard...")
    print("Open http://localhost:5000 to view")
    app.run(debug=True, host='0.0.0.0', port=5000)