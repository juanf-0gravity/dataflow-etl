# Contributing to DataFlow

We love your input! We want to make contributing to DataFlow as easy and transparent as possible, whether it's:

- Reporting a bug
- Discussing the current state of the code
- Submitting a fix
- Proposing new features
- Becoming a maintainer

## Development Process

We use GitHub to host code, to track issues and feature requests, as well as accept pull requests.

### Pull Requests

1. Fork the repo and create your branch from `master`.
2. If you've added code that should be tested, add tests.
3. If you've changed APIs, update the documentation.
4. Ensure the test suite passes.
5. Make sure your code lints.
6. Issue that pull request!

## Setting Up Development Environment

### Prerequisites

- Python 3.7 or higher
- Docker and Docker Compose
- PostgreSQL (optional, can use Docker)
- Redis (optional, can use Docker)

### Quick Setup

```bash
# Clone the repository
git clone https://github.com/dataflow/dataflow.git
cd dataflow

# Install development dependencies
make dev-install

# Start development services
make run-dev-full

# Run tests to verify setup
make test
```

### Detailed Setup

1. **Create a virtual environment:**
   ```bash
   python -m venv venv
   source venv/bin/activate  # On Windows: venv\Scripts\activate
   ```

2. **Install dependencies:**
   ```bash
   pip install -r requirements.txt
   pip install -e .[dev,all]
   ```

3. **Set up pre-commit hooks:**
   ```bash
   pre-commit install
   ```

4. **Configure environment:**
   ```bash
   cp config/development.yml.example config/development.yml
   # Edit config/development.yml with your settings
   ```

5. **Start services:**
   ```bash
   docker-compose up -d postgres redis kafka
   ```

6. **Initialize database:**
   ```bash
   alembic upgrade head
   ```

7. **Run the application:**
   ```bash
   dataflow server
   ```

## Development Guidelines

### Code Style

We use several tools to maintain code quality:

- **Black** for code formatting
- **flake8** for linting
- **mypy** for type checking
- **isort** for import sorting

Run all checks with:
```bash
make lint
make type-check
make format
```

### Testing

We maintain high test coverage and require tests for all new features:

```bash
# Run all tests
make test

# Run with coverage
make test-cov

# Run specific test categories
make test-integration
make test-e2e
```

### Documentation

- Update docstrings for all public methods
- Add examples for new features
- Update README.md if needed
- Build docs locally: `make docs`

## Contribution Types

### Bug Reports

**Great Bug Reports** tend to have:

- A quick summary and/or background
- Steps to reproduce
  - Be specific!
  - Give sample code if you can
- What you expected would happen
- What actually happens
- Notes (possibly including why you think this might be happening, or stuff you tried that didn't work)

### Feature Requests

We track feature requests as GitHub issues. Create an issue and provide:

- **Is your feature request related to a problem?** A clear description of the problem.
- **Describe the solution you'd like.** A clear and concise description.
- **Describe alternatives you've considered.** Alternative solutions or features.
- **Additional context.** Any other context, screenshots, or examples.

### Code Contributions

#### Architecture Guidelines

When contributing code, please follow these architectural principles:

1. **Modularity**: Keep components loosely coupled and highly cohesive
2. **Extensibility**: Design for pluggability (connectors, processors, validators)
3. **Scalability**: Consider performance implications and resource usage
4. **Reliability**: Handle errors gracefully and provide meaningful error messages
5. **Observability**: Add appropriate logging, metrics, and monitoring hooks

#### Connector Development

When adding new connectors:

1. Inherit from appropriate base classes (`Source`, `Sink`, `BatchSource`, etc.)
2. Implement all abstract methods
3. Add comprehensive error handling
4. Include connection testing capabilities
5. Add configuration validation
6. Write thorough tests including integration tests
7. Update documentation

Example connector structure:
```python
class MyConnector(BatchSource):
    def __init__(self, config: MyConnectorConfig):
        super().__init__(config)
        # Initialization code
    
    def connect(self) -> None:
        # Connection logic
    
    def validate_config(self) -> List[str]:
        # Configuration validation
    
    def read_batch(self, offset: int, limit: int, context: ExecutionContext) -> List[Dict[str, Any]]:
        # Data reading logic
```

#### Processor Development

For data processors:

1. Inherit from `Processor` base class
2. Implement `process` method
3. Handle streaming data efficiently
4. Add proper error handling and logging
5. Support context passing for monitoring

#### Validation Rules

When adding validation rules:

1. Inherit from `ValidationRule`
2. Implement `validate` method
3. Return detailed `ValidationResult`
4. Add comprehensive tests
5. Document rule behavior clearly

## Commit Messages

We follow the [Conventional Commits](https://conventionalcommits.org/) specification:

```
<type>[optional scope]: <description>

[optional body]

[optional footer(s)]
```

Types:
- `feat`: A new feature
- `fix`: A bug fix
- `docs`: Documentation only changes
- `style`: Changes that do not affect the meaning of the code
- `refactor`: A code change that neither fixes a bug nor adds a feature
- `perf`: A code change that improves performance
- `test`: Adding missing tests or correcting existing tests
- `build`: Changes that affect the build system or external dependencies
- `ci`: Changes to CI configuration files and scripts

Examples:
```
feat(connectors): add MongoDB source connector
fix(engine): handle connection timeouts properly
docs(readme): update installation instructions
```

## Release Process

### Versioning

We follow [Semantic Versioning](https://semver.org/):

- **MAJOR**: Breaking changes
- **MINOR**: New features (backward compatible)
- **PATCH**: Bug fixes (backward compatible)

### Release Checklist

For maintainers creating releases:

1. Update version in `setup.py` and `__init__.py`
2. Update `CHANGELOG.md`
3. Run full test suite: `make ci-test`
4. Create release PR and get approval
5. Merge to master
6. Create and push git tag: `git tag v1.2.3 && git push origin v1.2.3`
7. CI will automatically build and publish to PyPI
8. Create GitHub release with release notes

## Security

### Reporting Security Vulnerabilities

**Please do not report security vulnerabilities through public GitHub issues.**

Instead, send an email to security@dataflow.io with:
- Description of the vulnerability
- Steps to reproduce
- Potential impact
- Suggested fix (if any)

We'll acknowledge receipt within 24 hours and provide a detailed response within 72 hours.

### Security Best Practices

When contributing:

- Never commit secrets, API keys, or passwords
- Use environment variables for sensitive configuration
- Validate all user inputs
- Use secure defaults
- Follow OWASP guidelines for web security
- Regularly update dependencies

## Performance Considerations

### Benchmarking

Before and after making performance-related changes:

1. Run benchmarks: `make benchmark`
2. Profile critical code paths
3. Document performance impact in PR
4. Consider memory usage and CPU utilization

### Memory Usage

- Use generators and iterators for large datasets
- Implement proper cleanup in connectors
- Monitor memory usage in long-running processes
- Use connection pooling appropriately

## Community

### Communication Channels

- **GitHub Issues**: Bug reports and feature requests
- **GitHub Discussions**: General questions and community discussions
- **Slack**: Real-time chat with maintainers and community
- **Email**: security@dataflow.io for security issues

### Code of Conduct

This project adheres to the Contributor Covenant [code of conduct](CODE_OF_CONDUCT.md). By participating, you are expected to uphold this code.

### Recognition

Contributors will be recognized in:
- `CONTRIBUTORS.md` file
- GitHub contributors list
- Release notes for significant contributions
- Annual contributor recognition

## Getting Help

- Check existing issues and documentation first
- Use GitHub Discussions for questions
- Join our Slack channel for real-time help
- Tag maintainers in issues if urgent

## License

By contributing to DataFlow, you agree that your contributions will be licensed under the [Apache License 2.0](LICENSE).

## Thank You

Your contributions make DataFlow better for everyone. Whether you're fixing typos, adding features, or reporting bugs, every contribution matters!

---

*This contributing guide is inspired by the open-source contributing guides for Facebook's Draft and other projects.*