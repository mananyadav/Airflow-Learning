"""
File Validation Helper Functions
Modular validation functions that can be used as needed
"""

import re
from typing import Dict, List, Callable
from datetime import datetime

class FileValidator:
    """Base class for file validation"""
    
    def __init__(self):
        self.validation_rules = {}
    
    def register_rule(self, rule_name: str, rule_func: Callable):
        """Register a validation rule"""
        self.validation_rules[rule_name] = rule_func
    
    def validate_file(self, blob, batch_id: str, enabled_rules: List[str] = None, output_format: str = 'flattened') -> Dict:
        """Validate a single file using enabled rules"""
        file_name = blob.name.split('/')[-1]
        file_extension = file_name.split('.')[-1].lower() if '.' in file_name else 'unknown'
        
        # Flattened audit record for better queryability
        audit_record = {
            'batch_id': batch_id,
            'file_path': blob.name,
            'file_name': file_name,
            'file_size': blob.size,
            'file_extension': file_extension,
            'validation_timestamp': datetime.utcnow().isoformat(),
            'is_valid': True,
            'error_count': 0,
            'errors_concatenated': '',  # All errors as single string
            # Individual rule results as separate columns
            'empty_file_passed': None,
            'naming_convention_passed': None,
            'file_size_range_passed': None,
            'file_extension_passed': None
        }
        
        # Apply enabled validation rules
        rules_to_run = enabled_rules or list(self.validation_rules.keys())
        all_errors = []
        
        for rule_name in rules_to_run:
            if rule_name in self.validation_rules:
                try:
                    result = self.validation_rules[rule_name](blob, file_name, file_extension)
                    # Store individual rule results as separate columns
                    audit_record[f'{rule_name}_passed'] = result['passed']
                    
                    if not result['passed']:
                        all_errors.extend(result.get('errors', []))
                        
                except Exception as e:
                    audit_record[f'{rule_name}_passed'] = False
                    all_errors.append(f"{rule_name}_ERROR: {str(e)}")
        
        # Flatten error information
        audit_record['error_count'] = len(all_errors)
        audit_record['errors_concatenated'] = '|'.join(all_errors) if all_errors else ''
        audit_record['is_valid'] = len(all_errors) == 0
        
        if output_format == 'detailed':
            return self.validate_file_detailed(blob, batch_id, enabled_rules)
        return audit_record
    
    def validate_file_detailed(self, blob, batch_id: str, enabled_rules: List[str] = None) -> List[Dict]:
        """Validate file and return one row per validation rule"""
        file_name = blob.name.split('/')[-1]
        file_extension = file_name.split('.')[-1].lower() if '.' in file_name else 'unknown'
        base_timestamp = datetime.utcnow().isoformat()
        
        # Base file info
        base_record = {
            'batch_id': batch_id,
            'file_path': blob.name,
            'file_name': file_name,
            'file_size': blob.size,
            'file_extension': file_extension,
            'validation_timestamp': base_timestamp
        }
        
        validation_records = []
        rules_to_run = enabled_rules or list(self.validation_rules.keys())
        
        for rule_name in rules_to_run:
            if rule_name in self.validation_rules:
                try:
                    result = self.validation_rules[rule_name](blob, file_name, file_extension)
                    record = {
                        **base_record,
                        'rule_name': rule_name,
                        'rule_passed': result['passed'],
                        'error_message': '|'.join(result.get('errors', [])),
                        'rule_details': str(result.get('details', {}))
                    }
                except Exception as e:
                    record = {
                        **base_record,
                        'rule_name': rule_name,
                        'rule_passed': False,
                        'error_message': f"{rule_name}_ERROR: {str(e)}",
                        'rule_details': '{}'
                    }
                
                validation_records.append(record)
        
        return validation_records

# Individual validation functions
def validate_empty_file(blob, file_name: str, file_extension: str) -> Dict:
    """Check if file is empty"""
    is_empty = blob.size == 0
    return {
        'passed': not is_empty,
        'errors': ['EMPTY_FILE'] if is_empty else [],
        'details': {'file_size': blob.size}
    }

def validate_naming_convention(blob, file_name: str, file_extension: str) -> Dict:
    """Check file naming convention"""
    naming_patterns = {
        'json': r'^[a-zA-Z0-9_]+\.json$',
        'csv': r'^[a-zA-Z0-9_]+\.csv$',
        'parquet': r'^[a-zA-Z0-9_]+\.parquet$'
    }
    
    if file_extension in naming_patterns:
        naming_valid = bool(re.match(naming_patterns[file_extension], file_name))
    else:
        naming_valid = False
    
    return {
        'passed': naming_valid,
        'errors': ['NAMING_CONVENTION_VIOLATION'] if not naming_valid else [],
        'details': {'pattern': naming_patterns.get(file_extension, 'unknown'), 'file_name': file_name}
    }

def validate_file_size_range(blob, file_name: str, file_extension: str, min_size: int = 1, max_size: int = 100*1024*1024) -> Dict:
    """Check if file size is within acceptable range"""
    file_size = blob.size
    size_valid = min_size <= file_size <= max_size
    
    errors = []
    if file_size < min_size:
        errors.append('FILE_TOO_SMALL')
    if file_size > max_size:
        errors.append('FILE_TOO_LARGE')
    
    return {
        'passed': size_valid,
        'errors': errors,
        'details': {'file_size': file_size, 'min_size': min_size, 'max_size': max_size}
    }

def validate_file_extension(blob, file_name: str, file_extension: str, allowed_extensions: List[str] = None) -> Dict:
    """Check if file extension is allowed"""
    allowed_extensions = allowed_extensions or ['json', 'csv', 'parquet']
    extension_valid = file_extension in allowed_extensions
    
    return {
        'passed': extension_valid,
        'errors': ['INVALID_EXTENSION'] if not extension_valid else [],
        'details': {'file_extension': file_extension, 'allowed_extensions': allowed_extensions}
    }

# Pre-configured validator instances
def get_basic_validator() -> FileValidator:
    """Get validator with basic rules (empty file + naming)"""
    validator = FileValidator()
    validator.register_rule('empty_file', validate_empty_file)
    validator.register_rule('naming_convention', validate_naming_convention)
    return validator

def get_comprehensive_validator() -> FileValidator:
    """Get validator with all available rules"""
    validator = FileValidator()
    validator.register_rule('empty_file', validate_empty_file)
    validator.register_rule('naming_convention', validate_naming_convention)
    validator.register_rule('file_size_range', validate_file_size_range)
    validator.register_rule('file_extension', validate_file_extension)
    return validator

def get_custom_validator(rules_config: Dict) -> FileValidator:
    """Get validator with custom rule configuration"""
    validator = FileValidator()
    
    # Map rule names to functions
    available_rules = {
        'empty_file': validate_empty_file,
        'naming_convention': validate_naming_convention,
        'file_size_range': validate_file_size_range,
        'file_extension': validate_file_extension
    }
    
    for rule_name, rule_config in rules_config.items():
        if rule_name in available_rules:
            if rule_config.get('enabled', True):
                validator.register_rule(rule_name, available_rules[rule_name])
    
    return validator