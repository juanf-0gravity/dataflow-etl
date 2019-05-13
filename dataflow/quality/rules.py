"""
DataFlow Built-in Validation Rules

Collection of commonly used validation rules for data quality checking.
Includes null checks, range validation, format validation, and more.
"""

import re
from typing import Any, Dict, List, Optional, Callable, Union
from datetime import datetime
import logging

from dataflow.quality.validator import ValidationRule, ValidationResult, ValidationSeverity, ValidationAction


class NotNullRule(ValidationRule):
    """Validates that a field is not null/empty."""
    
    def __init__(
        self,
        field_name: str,
        allow_empty_string: bool = False,
        severity: ValidationSeverity = ValidationSeverity.ERROR,
        action: ValidationAction = ValidationAction.CONTINUE,
        message: Optional[str] = None
    ):
        super().__init__(field_name, severity, action, message)
        self.allow_empty_string = allow_empty_string
    
    def validate(self, value: Any, record: Dict[str, Any]) -> ValidationResult:
        """Check if value is not null/empty."""
        is_valid = True
        message = self.message
        
        if value is None:
            is_valid = False
            message = message or f"Field '{self.field_name}' cannot be null"
        elif isinstance(value, str) and not self.allow_empty_string and value.strip() == "":
            is_valid = False
            message = message or f"Field '{self.field_name}' cannot be empty string"
        elif hasattr(value, '__len__') and len(value) == 0:
            is_valid = False
            message = message or f"Field '{self.field_name}' cannot be empty"
        
        return ValidationResult(
            is_valid=is_valid,
            message=message,
            severity=self.severity,
            actual_value=value
        )
    
    def get_description(self) -> str:
        return f"Field '{self.field_name}' must not be null or empty"


class RangeRule(ValidationRule):
    """Validates that a numeric value is within a specified range."""
    
    def __init__(
        self,
        field_name: str,
        min_value: Optional[Union[int, float]] = None,
        max_value: Optional[Union[int, float]] = None,
        inclusive: bool = True,
        severity: ValidationSeverity = ValidationSeverity.ERROR,
        action: ValidationAction = ValidationAction.CONTINUE,
        message: Optional[str] = None
    ):
        super().__init__(field_name, severity, action, message)
        self.min_value = min_value
        self.max_value = max_value
        self.inclusive = inclusive
        
        if min_value is None and max_value is None:
            raise ValueError("At least one of min_value or max_value must be specified")
    
    def validate(self, value: Any, record: Dict[str, Any]) -> ValidationResult:
        """Check if value is within range."""
        if value is None:
            return ValidationResult(is_valid=True)  # Null values pass range check
        
        try:
            numeric_value = float(value)
        except (TypeError, ValueError):
            return ValidationResult(
                is_valid=False,
                message=f"Field '{self.field_name}' must be numeric for range validation",
                severity=self.severity,
                actual_value=value
            )
        
        is_valid = True
        message = self.message
        
        if self.min_value is not None:
            if self.inclusive and numeric_value < self.min_value:
                is_valid = False
            elif not self.inclusive and numeric_value <= self.min_value:
                is_valid = False
        
        if self.max_value is not None and is_valid:
            if self.inclusive and numeric_value > self.max_value:
                is_valid = False
            elif not self.inclusive and numeric_value >= self.max_value:
                is_valid = False
        
        if not is_valid and not message:
            range_desc = []
            if self.min_value is not None:
                op = ">=" if self.inclusive else ">"
                range_desc.append(f"{op} {self.min_value}")
            if self.max_value is not None:
                op = "<=" if self.inclusive else "<"
                range_desc.append(f"{op} {self.max_value}")
            
            message = f"Field '{self.field_name}' must be {' and '.join(range_desc)}"
        
        return ValidationResult(
            is_valid=is_valid,
            message=message,
            severity=self.severity,
            actual_value=value,
            expected_value=f"[{self.min_value}, {self.max_value}]"
        )
    
    def get_description(self) -> str:
        return f"Field '{self.field_name}' must be within range [{self.min_value}, {self.max_value}]"


class RegexRule(ValidationRule):
    """Validates that a string value matches a regular expression pattern."""
    
    def __init__(
        self,
        field_name: str,
        pattern: str,
        flags: int = 0,
        severity: ValidationSeverity = ValidationSeverity.ERROR,
        action: ValidationAction = ValidationAction.CONTINUE,
        message: Optional[str] = None
    ):
        super().__init__(field_name, severity, action, message)
        self.pattern = pattern
        self.regex = re.compile(pattern, flags)
    
    def validate(self, value: Any, record: Dict[str, Any]) -> ValidationResult:
        """Check if value matches regex pattern."""
        if value is None:
            return ValidationResult(is_valid=True)  # Null values pass regex check
        
        str_value = str(value)
        is_valid = bool(self.regex.match(str_value))
        
        message = self.message
        if not is_valid and not message:
            message = f"Field '{self.field_name}' does not match required pattern: {self.pattern}"
        
        return ValidationResult(
            is_valid=is_valid,
            message=message,
            severity=self.severity,
            actual_value=value,
            expected_value=f"matches /{self.pattern}/"
        )
    
    def get_description(self) -> str:
        return f"Field '{self.field_name}' must match pattern: {self.pattern}"


class InRule(ValidationRule):
    """Validates that a value is in a specified list of allowed values."""
    
    def __init__(
        self,
        field_name: str,
        allowed_values: List[Any],
        case_sensitive: bool = True,
        severity: ValidationSeverity = ValidationSeverity.ERROR,
        action: ValidationAction = ValidationAction.CONTINUE,
        message: Optional[str] = None
    ):
        super().__init__(field_name, severity, action, message)
        self.allowed_values = allowed_values
        self.case_sensitive = case_sensitive
        
        # Preprocess for case-insensitive comparison
        if not case_sensitive:
            self.allowed_values_lower = [
                str(v).lower() if v is not None else None 
                for v in allowed_values
            ]
    
    def validate(self, value: Any, record: Dict[str, Any]) -> ValidationResult:
        """Check if value is in allowed list."""
        if value is None:
            is_valid = None in self.allowed_values
        elif self.case_sensitive:
            is_valid = value in self.allowed_values
        else:
            str_value = str(value).lower()
            is_valid = str_value in self.allowed_values_lower
        
        message = self.message
        if not is_valid and not message:
            message = f"Field '{self.field_name}' must be one of: {self.allowed_values}"
        
        return ValidationResult(
            is_valid=is_valid,
            message=message,
            severity=self.severity,
            actual_value=value,
            expected_value=self.allowed_values
        )
    
    def get_description(self) -> str:
        return f"Field '{self.field_name}' must be one of: {self.allowed_values}"


class UniqueRule(ValidationRule):
    """Validates that values in a field are unique across records."""
    
    def __init__(
        self,
        field_name: str,
        severity: ValidationSeverity = ValidationSeverity.ERROR,
        action: ValidationAction = ValidationAction.CONTINUE,
        message: Optional[str] = None
    ):
        super().__init__(field_name, severity, action, message)
        self.seen_values = set()
    
    def validate(self, value: Any, record: Dict[str, Any]) -> ValidationResult:
        """Check if value is unique."""
        if value is None:
            return ValidationResult(is_valid=True)  # Null values are considered unique
        
        is_valid = value not in self.seen_values
        self.seen_values.add(value)
        
        message = self.message
        if not is_valid and not message:
            message = f"Field '{self.field_name}' value '{value}' is not unique"
        
        return ValidationResult(
            is_valid=is_valid,
            message=message,
            severity=self.severity,
            actual_value=value
        )
    
    def get_description(self) -> str:
        return f"Field '{self.field_name}' values must be unique"


class DateFormatRule(ValidationRule):
    """Validates that a string value matches a date format."""
    
    def __init__(
        self,
        field_name: str,
        date_format: str = "%Y-%m-%d",
        severity: ValidationSeverity = ValidationSeverity.ERROR,
        action: ValidationAction = ValidationAction.CONTINUE,
        message: Optional[str] = None
    ):
        super().__init__(field_name, severity, action, message)
        self.date_format = date_format
    
    def validate(self, value: Any, record: Dict[str, Any]) -> ValidationResult:
        """Check if value matches date format."""
        if value is None:
            return ValidationResult(is_valid=True)
        
        str_value = str(value)
        
        try:
            datetime.strptime(str_value, self.date_format)
            is_valid = True
            message = None
        except ValueError:
            is_valid = False
            message = self.message or f"Field '{self.field_name}' is not a valid date in format {self.date_format}"
        
        return ValidationResult(
            is_valid=is_valid,
            message=message,
            severity=self.severity,
            actual_value=value,
            expected_value=f"date format: {self.date_format}"
        )
    
    def get_description(self) -> str:
        return f"Field '{self.field_name}' must be a valid date in format {self.date_format}"


class LengthRule(ValidationRule):
    """Validates that a string/array has a specified length."""
    
    def __init__(
        self,
        field_name: str,
        min_length: Optional[int] = None,
        max_length: Optional[int] = None,
        exact_length: Optional[int] = None,
        severity: ValidationSeverity = ValidationSeverity.ERROR,
        action: ValidationAction = ValidationAction.CONTINUE,
        message: Optional[str] = None
    ):
        super().__init__(field_name, severity, action, message)
        self.min_length = min_length
        self.max_length = max_length
        self.exact_length = exact_length
        
        if exact_length is None and min_length is None and max_length is None:
            raise ValueError("At least one length constraint must be specified")
    
    def validate(self, value: Any, record: Dict[str, Any]) -> ValidationResult:
        """Check if value has correct length."""
        if value is None:
            return ValidationResult(is_valid=True)
        
        try:
            length = len(value)
        except TypeError:
            return ValidationResult(
                is_valid=False,
                message=f"Field '{self.field_name}' does not have a length property",
                severity=self.severity,
                actual_value=value
            )
        
        is_valid = True
        message = self.message
        
        if self.exact_length is not None:
            is_valid = length == self.exact_length
            if not is_valid and not message:
                message = f"Field '{self.field_name}' must have exactly {self.exact_length} characters"
        else:
            if self.min_length is not None and length < self.min_length:
                is_valid = False
                if not message:
                    message = f"Field '{self.field_name}' must have at least {self.min_length} characters"
            
            if self.max_length is not None and length > self.max_length:
                is_valid = False
                if not message:
                    message = f"Field '{self.field_name}' must have at most {self.max_length} characters"
        
        return ValidationResult(
            is_valid=is_valid,
            message=message,
            severity=self.severity,
            actual_value=value,
            details={'actual_length': length}
        )
    
    def get_description(self) -> str:
        if self.exact_length is not None:
            return f"Field '{self.field_name}' must have exactly {self.exact_length} characters"
        
        constraints = []
        if self.min_length is not None:
            constraints.append(f"at least {self.min_length}")
        if self.max_length is not None:
            constraints.append(f"at most {self.max_length}")
        
        return f"Field '{self.field_name}' must have {' and '.join(constraints)} characters"


class EmailRule(ValidationRule):
    """Validates that a string value is a valid email address."""
    
    EMAIL_PATTERN = re.compile(
        r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$'
    )
    
    def __init__(
        self,
        field_name: str,
        severity: ValidationSeverity = ValidationSeverity.ERROR,
        action: ValidationAction = ValidationAction.CONTINUE,
        message: Optional[str] = None
    ):
        super().__init__(field_name, severity, action, message)
    
    def validate(self, value: Any, record: Dict[str, Any]) -> ValidationResult:
        """Check if value is a valid email."""
        if value is None:
            return ValidationResult(is_valid=True)
        
        str_value = str(value).strip()
        is_valid = bool(self.EMAIL_PATTERN.match(str_value))
        
        message = self.message
        if not is_valid and not message:
            message = f"Field '{self.field_name}' is not a valid email address"
        
        return ValidationResult(
            is_valid=is_valid,
            message=message,
            severity=self.severity,
            actual_value=value
        )
    
    def get_description(self) -> str:
        return f"Field '{self.field_name}' must be a valid email address"


class CustomRule(ValidationRule):
    """Custom validation rule that uses a user-defined function."""
    
    def __init__(
        self,
        field_name: str,
        validation_func: Callable[[Any, Dict[str, Any]], bool],
        severity: ValidationSeverity = ValidationSeverity.ERROR,
        action: ValidationAction = ValidationAction.CONTINUE,
        message: Optional[str] = None
    ):
        super().__init__(field_name, severity, action, message)
        self.validation_func = validation_func
    
    def validate(self, value: Any, record: Dict[str, Any]) -> ValidationResult:
        """Run custom validation function."""
        try:
            is_valid = bool(self.validation_func(value, record))
            message = self.message
            
            if not is_valid and not message:
                message = f"Field '{self.field_name}' failed custom validation"
            
            return ValidationResult(
                is_valid=is_valid,
                message=message,
                severity=self.severity,
                actual_value=value
            )
            
        except Exception as e:
            return ValidationResult(
                is_valid=False,
                message=f"Custom validation error for field '{self.field_name}': {str(e)}",
                severity=ValidationSeverity.ERROR,
                actual_value=value
            )
    
    def get_description(self) -> str:
        return f"Field '{self.field_name}' custom validation"


class ConditionalRule(ValidationRule):
    """Validation rule that only applies when a condition is met."""
    
    def __init__(
        self,
        field_name: str,
        base_rule: ValidationRule,
        condition_func: Callable[[Dict[str, Any]], bool],
        severity: ValidationSeverity = ValidationSeverity.ERROR,
        action: ValidationAction = ValidationAction.CONTINUE,
        message: Optional[str] = None
    ):
        super().__init__(field_name, severity, action, message)
        self.base_rule = base_rule
        self.condition_func = condition_func
    
    def validate(self, value: Any, record: Dict[str, Any]) -> ValidationResult:
        """Apply base rule only if condition is met."""
        try:
            should_validate = bool(self.condition_func(record))
            
            if not should_validate:
                return ValidationResult(is_valid=True)  # Skip validation
            
            return self.base_rule.validate(value, record)
            
        except Exception as e:
            return ValidationResult(
                is_valid=False,
                message=f"Condition evaluation error for field '{self.field_name}': {str(e)}",
                severity=ValidationSeverity.ERROR,
                actual_value=value
            )
    
    def get_description(self) -> str:
        return f"Conditional validation for field '{self.field_name}': {self.base_rule.get_description()}"