# Configuration for pipelines
# This is getting messy, need to think about how to structure this better

import os

DEFAULT_CONFIG = {
    'postgres': {
        'host': 'localhost',
        'port': 5432,
        'database': 'mydb',
        'user': 'postgres',
        'password': os.getenv('DB_PASSWORD', 'password')
    }
}

def get_connection_string(db_config):
    return f"postgresql://{db_config['user']}:{db_config['password']}@{db_config['host']}:{db_config['port']}/{db_config['database']}"