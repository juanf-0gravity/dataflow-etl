#!/usr/bin/env python3
# Basic data validation - catching too many bad records

def validate_email(email):
    """Very basic email validation"""
    if not email or '@' not in email or '.' not in email:
        return False
    return True

def validate_required(value, field_name):
    """Check if required field is present"""
    if value is None or value == '':
        print(f"Missing required field: {field_name}")
        return False
    return True

def validate_numeric(value, field_name):
    """Check if value is numeric"""
    try:
        float(value)
        return True
    except (ValueError, TypeError):
        print(f"Non-numeric value in {field_name}: {value}")
        return False

def validate_record(record, rules):
    """Validate a record against rules"""
    errors = []
    
    for field, rule_list in rules.items():
        value = record.get(field)
        
        for rule in rule_list:
            if rule == 'required' and not validate_required(value, field):
                errors.append(f"{field} is required")
            elif rule == 'email' and value and not validate_email(value):
                errors.append(f"{field} is not a valid email")
            elif rule == 'numeric' and value and not validate_numeric(value, field):
                errors.append(f"{field} must be numeric")
    
    return errors

# Example usage
if __name__ == "__main__":
    test_record = {
        'id': '123',
        'email': 'invalid-email',
        'name': 'John Doe'
    }
    
    rules = {
        'id': ['required', 'numeric'],
        'email': ['required', 'email'], 
        'name': ['required']
    }
    
    errors = validate_record(test_record, rules)
    if errors:
        print("Validation errors:")
        for error in errors:
            print(f"  - {error}")
    else:
        print("Record is valid")