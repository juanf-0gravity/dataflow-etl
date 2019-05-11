#!/usr/bin/env python3
# Quick and dirty tests
# Should probably use pytest or something

from connectors import PostgresConnector, JSONWriter
import tempfile
import os

def test_json_writer():
    test_data = [{"id": 1, "name": "test"}]
    
    with tempfile.NamedTemporaryFile(mode='w', delete=False, suffix='.json') as f:
        temp_file = f.name
    
    writer = JSONWriter(temp_file)
    writer.write(test_data)
    
    # Check file exists and has content
    assert os.path.exists(temp_file)
    with open(temp_file, 'r') as f:
        import json
        data = json.load(f)
        assert data == test_data
    
    os.unlink(temp_file)
    print("JSONWriter test passed")

if __name__ == "__main__":
    test_json_writer()
    print("All tests passed!")