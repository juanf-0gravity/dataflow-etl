#!/usr/bin/env python3

from setuptools import setup, find_packages

with open('README.md', 'r') as f:
    long_description = f.read()

with open('requirements.txt', 'r') as f:
    requirements = [line.strip() for line in f if line.strip() and not line.startswith('#')]

setup(
    name='dataflow-platform',
    version='0.3.0',
    author='Juan Flores',
    author_email='93880186+juanf-0gravity@users.noreply.github.com',
    description='A data pipeline platform for ETL workflows',
    long_description=long_description,
    long_description_content_type='text/markdown',
    packages=find_packages(),
    install_requires=requirements,
    classifiers=[
        'Development Status :: 3 - Alpha',
        'Intended Audience :: Developers',
        'License :: OSI Approved :: MIT License',
        'Programming Language :: Python :: 3',
        'Programming Language :: Python :: 3.7',
    ],
    python_requires='>=3.6',
    entry_points={
        'console_scripts': [
            'dataflow=dataflow.cli.main:cli',
        ],
    },
)