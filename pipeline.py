#!/usr/bin/env python3

# Simple pipeline runner - just testing ideas

import sys

def run_pipeline(source, target):
    print(f"Moving data from {source} to {target}")
    # TODO: actually implement this
    pass

if __name__ == "__main__":
    if len(sys.argv) != 3:
        print("Usage: python pipeline.py <source> <target>")
        sys.exit(1)
    
    source = sys.argv[1] 
    target = sys.argv[2]
    run_pipeline(source, target)