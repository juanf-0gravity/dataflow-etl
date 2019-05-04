#!/usr/bin/env python3

# Simple pipeline runner - actually trying to read from postgres now

import sys
import psycopg2
import json

def read_from_postgres(connection_string, query):
    """Read data from postgres and return as list of dicts"""
    try:
        conn = psycopg2.connect(connection_string)
        cursor = conn.cursor()
        cursor.execute(query)
        
        # Get column names
        columns = [desc[0] for desc in cursor.description]
        
        # Fetch all rows and convert to dict
        rows = cursor.fetchall()
        result = []
        for row in rows:
            result.append(dict(zip(columns, row)))
        
        conn.close()
        return result
    except Exception as e:
        print(f"Database error: {e}")
        return []

def write_to_json(data, filename):
    """Write data to JSON file"""
    with open(filename, 'w') as f:
        json.dump(data, f, indent=2, default=str)
    print(f"Wrote {len(data)} records to {filename}")

def run_pipeline(source, target):
    # For now, hardcode postgres to JSON
    if not source.startswith('postgresql://'):
        print("Only postgres sources supported for now")
        return
    
    if not target.endswith('.json'):
        print("Only JSON output supported for now") 
        return
        
    # BUG: This breaks if users table doesn't exist!
    # TODO: make query configurable
    query = "SELECT * FROM users LIMIT 10" 
    data = read_from_postgres(source, query)
    if data:
        write_to_json(data, target)
    else:
        print("No data found or query failed")

if __name__ == "__main__":
    if len(sys.argv) != 3:
        print("Usage: python pipeline.py <postgres_connection_string> <output.json>")
        sys.exit(1)
    
    source = sys.argv[1] 
    target = sys.argv[2]
    run_pipeline(source, target)