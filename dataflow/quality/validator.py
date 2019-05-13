"""
DataFlow Data Quality Validator

Core validation framework for ensuring data quality throughout ETL pipelines.
Supports built-in rules, custom validators, and configurable error handling.
"""

import time
from abc import ABC, abstractmethod
from typing import Dict, Any, List, Optional, Iterator, Callable, Union
from dataclasses import dataclass, field
from enum import Enum
import logging
import re

from dataflow.core.context import ExecutionContext


class ValidationSeverity(Enum):
    """Severity levels for validation failures."""
    INFO = "info"
    WARNING = "warning" 
    ERROR = "error"
    CRITICAL = "critical"


class ValidationAction(Enum):
    """Actions to take when validation fails."""
    CONTINUE = "continue"    # Log and continue processing
    FILTER = "filter"       # Remove invalid records
    FAIL = "fail"          # Stop pipeline execution
    QUARANTINE = "quarantine"  # Move to separate output


@dataclass
class ValidationResult:
    """Result of a validation operation."""
    is_valid: bool
    field_name: Optional[str] = None
    rule_name: Optional[str] = None
    message: Optional[str] = None
    severity: ValidationSeverity = ValidationSeverity.ERROR
    actual_value: Any = None
    expected_value: Any = None
    details: Dict[str, Any] = field(default_factory=dict)


@dataclass
class ValidationConfig:
    """Configuration for validation behavior."""
    # Error handling
    default_action: ValidationAction = ValidationAction.CONTINUE
    stop_on_critical: bool = True
    max_errors: Optional[int] = None
    error_sample_size: int = 10
    
    # Performance
    validate_sample_only: bool = False
    sample_size: int = 1000
    sample_rate: float = 0.1
    
    # Reporting
    collect_statistics: bool = True
    track_field_stats: bool = True


class ValidationRule(ABC):
    """Abstract base class for validation rules."""
    
    def __init__(
        self,
        field_name: str,
        severity: ValidationSeverity = ValidationSeverity.ERROR,
        action: ValidationAction = ValidationAction.CONTINUE,
        message: Optional[str] = None
    ):
        self.field_name = field_name
        self.severity = severity
        self.action = action
        self.message = message
        self.rule_name = self.__class__.__name__
    
    @abstractmethod
    def validate(self, value: Any, record: Dict[str, Any]) -> ValidationResult:
        """Validate a single value and return result."""
        pass
    
    def get_description(self) -> str:
        """Get human-readable description of the rule."""
        return f"{self.rule_name} validation for field '{self.field_name}'"


class Validator:
    """
    Main validator class that orchestrates data quality validation.
    
    Supports:
    - Multiple validation rules per field
    - Configurable error handling
    - Performance optimizations (sampling)
    - Detailed quality reporting
    """
    
    def __init__(self, config: Optional[ValidationConfig] = None):
        self.config = config or ValidationConfig()
        self.rules: Dict[str, List[ValidationRule]] = {}
        self.global_rules: List[ValidationRule] = []
        
        # Statistics
        self.stats = {
            'total_records': 0,
            'valid_records': 0,
            'invalid_records': 0,
            'filtered_records': 0,
            'quarantined_records': 0,
            'field_failures': {},
            'rule_failures': {},
        }
        
        self.logger = logging.getLogger(__name__)
    
    def add_rule(self, rule: ValidationRule) -> 'Validator':
        """Add a validation rule for a specific field."""
        if rule.field_name not in self.rules:
            self.rules[rule.field_name] = []
        
        self.rules[rule.field_name].append(rule)
        self.logger.debug(f"Added rule {rule.rule_name} for field {rule.field_name}")
        return self
    
    def add_global_rule(self, rule: ValidationRule) -> 'Validator':
        """Add a global validation rule that applies to all records."""
        self.global_rules.append(rule)
        self.logger.debug(f"Added global rule {rule.rule_name}")
        return self
    
    def validate_record(self, record: Dict[str, Any]) -> List[ValidationResult]:
        """Validate a single record against all rules."""
        results = []
        
        # Field-specific rules
        for field_name, field_rules in self.rules.items():
            value = record.get(field_name)
            
            for rule in field_rules:
                try:
                    result = rule.validate(value, record)
                    result.field_name = field_name
                    result.rule_name = rule.rule_name
                    results.append(result)
                    
                    # Update statistics
                    if not result.is_valid:
                        self._update_failure_stats(field_name, rule.rule_name)
                
                except Exception as e:
                    # Rule execution error
                    error_result = ValidationResult(
                        is_valid=False,
                        field_name=field_name,
                        rule_name=rule.rule_name,
                        message=f"Rule execution error: {str(e)}",
                        severity=ValidationSeverity.ERROR,
                        actual_value=value
                    )
                    results.append(error_result)
                    self.logger.error(f"Error executing rule {rule.rule_name}: {e}")
        
        # Global rules
        for rule in self.global_rules:
            try:
                result = rule.validate(None, record)
                result.rule_name = rule.rule_name
                results.append(result)
                
                if not result.is_valid:
                    self._update_failure_stats("_global", rule.rule_name)
                    
            except Exception as e:
                error_result = ValidationResult(
                    is_valid=False,
                    rule_name=rule.rule_name,
                    message=f"Global rule execution error: {str(e)}",
                    severity=ValidationSeverity.ERROR
                )
                results.append(error_result)
        
        return results
    
    def validate_stream(
        self, 
        data: Iterator[Dict[str, Any]], 
        context: ExecutionContext
    ) -> Iterator[Dict[str, Any]]:
        """Validate a stream of records."""
        
        with context.stage("data_validation"):
            for record in data:
                self.stats['total_records'] += 1
                
                # Apply sampling if configured
                if self._should_skip_validation():
                    yield record
                    continue
                
                validation_results = self.validate_record(record)
                
                # Process validation results
                action = self._determine_action(validation_results)
                
                if action == ValidationAction.CONTINUE:
                    self.stats['valid_records'] += 1
                    yield record
                    
                elif action == ValidationAction.FILTER:
                    self.stats['filtered_records'] += 1
                    context.increment_records_filtered()
                    # Record is filtered out (not yielded)
                    
                elif action == ValidationAction.QUARANTINE:
                    self.stats['quarantined_records'] += 1
                    # Add validation metadata and yield
                    quarantined_record = record.copy()
                    quarantined_record['_validation_errors'] = [
                        result.__dict__ for result in validation_results if not result.is_valid
                    ]
                    yield quarantined_record
                    
                elif action == ValidationAction.FAIL:
                    # Log errors and raise exception
                    error_messages = [
                        result.message for result in validation_results 
                        if not result.is_valid and result.severity == ValidationSeverity.CRITICAL
                    ]
                    error_msg = f"Critical validation failure: {'; '.join(error_messages)}"
                    context.record_error(Exception(error_msg), "validation")
                    raise Exception(error_msg)
                
                # Record errors and warnings
                for result in validation_results:
                    if not result.is_valid:
                        if result.severity == ValidationSeverity.ERROR:
                            context.record_error(
                                Exception(result.message), 
                                "validation",
                                record_data=record
                            )
                        else:
                            context.record_warning(
                                result.message or "Validation warning",
                                "validation",
                                {'field': result.field_name, 'rule': result.rule_name}
                            )
                
                # Check if we should stop due to too many errors
                if self._should_stop_on_errors():
                    raise Exception(f"Stopped validation due to excessive errors (>{self.config.max_errors})")
    
    def validate_config(self) -> List[str]:
        """Validate validator configuration."""
        errors = []
        
        if not self.rules and not self.global_rules:
            errors.append("At least one validation rule must be configured")
        
        if self.config.sample_rate <= 0 or self.config.sample_rate > 1:
            errors.append("sample_rate must be between 0 and 1")
        
        return errors
    
    def get_statistics(self) -> Dict[str, Any]:
        """Get validation statistics."""
        total = self.stats['total_records']
        
        return {
            'total_records': total,
            'valid_records': self.stats['valid_records'],
            'invalid_records': self.stats['invalid_records'],
            'filtered_records': self.stats['filtered_records'],
            'quarantined_records': self.stats['quarantined_records'],
            'success_rate': self.stats['valid_records'] / total if total > 0 else 0,
            'error_rate': self.stats['invalid_records'] / total if total > 0 else 0,
            'field_failures': dict(self.stats['field_failures']),
            'rule_failures': dict(self.stats['rule_failures']),
        }
    
    def reset_statistics(self) -> None:
        """Reset validation statistics."""
        self.stats = {
            'total_records': 0,
            'valid_records': 0,
            'invalid_records': 0,
            'filtered_records': 0,
            'quarantined_records': 0,
            'field_failures': {},
            'rule_failures': {},
        }
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert validator to dictionary representation."""
        return {
            'type': 'validator',
            'config': {
                'default_action': self.config.default_action.value,
                'stop_on_critical': self.config.stop_on_critical,
                'max_errors': self.config.max_errors,
                'validate_sample_only': self.config.validate_sample_only,
                'sample_rate': self.config.sample_rate,
            },
            'rules': {
                field_name: [
                    {
                        'type': rule.__class__.__name__,
                        'severity': rule.severity.value,
                        'action': rule.action.value,
                        'message': rule.message,
                    }
                    for rule in field_rules
                ]
                for field_name, field_rules in self.rules.items()
            },
            'statistics': self.get_statistics()
        }
    
    def _should_skip_validation(self) -> bool:
        """Determine if validation should be skipped for performance."""
        if not self.config.validate_sample_only:
            return False
        
        # Simple sampling based on record count
        import random
        return random.random() > self.config.sample_rate
    
    def _determine_action(self, results: List[ValidationResult]) -> ValidationAction:
        """Determine action to take based on validation results."""
        has_failures = any(not result.is_valid for result in results)
        
        if not has_failures:
            return ValidationAction.CONTINUE
        
        # Check for critical failures
        critical_failures = [
            result for result in results 
            if not result.is_valid and result.severity == ValidationSeverity.CRITICAL
        ]
        
        if critical_failures:
            return ValidationAction.FAIL
        
        # Get the most severe action from failed rules
        actions = [
            result.details.get('action', self.config.default_action)
            for result in results if not result.is_valid
        ]
        
        # Priority: FAIL > QUARANTINE > FILTER > CONTINUE
        if ValidationAction.FAIL in actions:
            return ValidationAction.FAIL
        elif ValidationAction.QUARANTINE in actions:
            return ValidationAction.QUARANTINE
        elif ValidationAction.FILTER in actions:
            return ValidationAction.FILTER
        else:
            return ValidationAction.CONTINUE
    
    def _update_failure_stats(self, field_name: str, rule_name: str):
        """Update failure statistics."""
        self.stats['invalid_records'] += 1
        
        if field_name not in self.stats['field_failures']:
            self.stats['field_failures'][field_name] = 0
        self.stats['field_failures'][field_name] += 1
        
        if rule_name not in self.stats['rule_failures']:
            self.stats['rule_failures'][rule_name] = 0
        self.stats['rule_failures'][rule_name] += 1
    
    def _should_stop_on_errors(self) -> bool:
        """Check if validation should stop due to excessive errors."""
        if self.config.max_errors is None:
            return False
        
        return self.stats['invalid_records'] > self.config.max_errors


# Convenience builder for creating validators
class ValidatorBuilder:
    """Fluent builder for creating validators."""
    
    def __init__(self):
        self.validator = Validator()
    
    def field(self, field_name: str) -> 'FieldBuilder':
        """Start building rules for a field."""
        return FieldBuilder(self.validator, field_name)
    
    def config(self, config: ValidationConfig) -> 'ValidatorBuilder':
        """Set validator configuration."""
        self.validator.config = config
        return self
    
    def build(self) -> Validator:
        """Build and return the validator."""
        return self.validator


class FieldBuilder:
    """Builder for field-specific validation rules."""
    
    def __init__(self, validator: Validator, field_name: str):
        self.validator = validator
        self.field_name = field_name
    
    def not_null(self, message: Optional[str] = None) -> 'FieldBuilder':
        """Add not null validation."""
        from dataflow.quality.rules import NotNullRule
        rule = NotNullRule(self.field_name, message=message)
        self.validator.add_rule(rule)
        return self
    
    def range(self, min_val: Any, max_val: Any, message: Optional[str] = None) -> 'FieldBuilder':
        """Add range validation."""
        from dataflow.quality.rules import RangeRule
        rule = RangeRule(self.field_name, min_val, max_val, message=message)
        self.validator.add_rule(rule)
        return self
    
    def regex(self, pattern: str, message: Optional[str] = None) -> 'FieldBuilder':
        """Add regex validation."""
        from dataflow.quality.rules import RegexRule
        rule = RegexRule(self.field_name, pattern, message=message)
        self.validator.add_rule(rule)
        return self
    
    def in_list(self, values: List[Any], message: Optional[str] = None) -> 'FieldBuilder':
        """Add 'in list' validation."""
        from dataflow.quality.rules import InRule
        rule = InRule(self.field_name, values, message=message)
        self.validator.add_rule(rule)
        return self
    
    def custom(self, func: Callable[[Any, Dict[str, Any]], bool], message: Optional[str] = None) -> 'FieldBuilder':
        """Add custom validation function."""
        from dataflow.quality.rules import CustomRule
        rule = CustomRule(self.field_name, func, message=message)
        self.validator.add_rule(rule)
        return self
    
    def field(self, field_name: str) -> 'FieldBuilder':
        """Switch to another field."""
        return FieldBuilder(self.validator, field_name)
    
    def build(self) -> Validator:
        """Build and return the validator."""
        return self.validator