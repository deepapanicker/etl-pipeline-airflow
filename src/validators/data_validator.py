"""
Data Validator
Validates data quality and integrity
"""

import logging
from typing import List, Dict, Any, Optional
import pandas as pd

logger = logging.getLogger(__name__)


class DataValidator:
    """Validate data according to specified rules"""
    
    def __init__(self):
        """Initialize validator"""
        self.validation_rules = {
            'not_null_check': self._check_not_null,
            'data_type_check': self._check_data_types,
            'range_check': self._check_ranges,
            'uniqueness_check': self._check_uniqueness,
            'format_check': self._check_formats,
        }
    
    def validate(
        self,
        data: List[Dict[str, Any]],
        rules: List[str],
        custom_rules: Optional[List[Callable]] = None
    ) -> Dict[str, Any]:
        """
        Validate data according to rules
        
        Args:
            data: List of dictionaries containing data
            rules: List of validation rule names to apply
            custom_rules: Optional list of custom validation functions
            
        Returns:
            Dictionary with validation results
        """
        try:
            df = pd.DataFrame(data)
            errors = []
            warnings = []
            
            logger.info(f"Validating {len(df)} records")
            
            # Apply standard validation rules
            for rule in rules:
                if rule in self.validation_rules:
                    result = self.validation_rules[rule](df)
                    if result['errors']:
                        errors.extend(result['errors'])
                    if result['warnings']:
                        warnings.extend(result['warnings'])
                else:
                    logger.warning(f"Unknown validation rule: {rule}")
            
            # Apply custom validation rules
            if custom_rules:
                for custom_rule in custom_rules:
                    result = custom_rule(df)
                    if result.get('errors'):
                        errors.extend(result['errors'])
                    if result.get('warnings'):
                        warnings.extend(result['warnings'])
            
            is_valid = len(errors) == 0
            
            validation_result = {
                'is_valid': is_valid,
                'errors': errors,
                'warnings': warnings,
                'records_validated': len(df),
                'records_passed': len(df) - len([e for e in errors if 'record' in str(e).lower()])
            }
            
            if is_valid:
                logger.info("Data validation passed")
            else:
                logger.warning(f"Data validation failed with {len(errors)} errors")
            
            return validation_result
            
        except Exception as e:
            logger.error(f"Error during validation: {str(e)}")
            raise
    
    def _check_not_null(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Check for null values in required columns"""
        errors = []
        warnings = []
        
        # Define required columns (customize as needed)
        required_columns = ['id']  # Add your required columns
        
        for col in required_columns:
            if col in df.columns:
                null_count = df[col].isnull().sum()
                if null_count > 0:
                    errors.append(f"Column {col} has {null_count} null values")
        
        return {'errors': errors, 'warnings': warnings}
    
    def _check_data_types(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Check data types"""
        errors = []
        warnings = []
        
        # Example: Check if numeric columns are actually numeric
        numeric_columns = ['price', 'quantity', 'amount']
        for col in numeric_columns:
            if col in df.columns:
                if not pd.api.types.is_numeric_dtype(df[col]):
                    errors.append(f"Column {col} should be numeric but is {df[col].dtype}")
        
        return {'errors': errors, 'warnings': warnings}
    
    def _check_ranges(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Check value ranges"""
        errors = []
        warnings = []
        
        # Example: Check if age is in valid range
        if 'age' in df.columns:
            invalid_ages = df[(df['age'] < 0) | (df['age'] > 150)]
            if len(invalid_ages) > 0:
                errors.append(f"Found {len(invalid_ages)} records with invalid age values")
        
        return {'errors': errors, 'warnings': warnings}
    
    def _check_uniqueness(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Check for unique constraints"""
        errors = []
        warnings = []
        
        # Check if ID column is unique
        if 'id' in df.columns:
            duplicates = df[df.duplicated(subset=['id'], keep=False)]
            if len(duplicates) > 0:
                errors.append(f"Found {len(duplicates)} duplicate IDs")
        
        return {'errors': errors, 'warnings': warnings}
    
    def _check_formats(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Check data formats"""
        errors = []
        warnings = []
        
        # Check email format
        if 'email' in df.columns:
            import re
            email_pattern = r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$'
            invalid_emails = df[~df['email'].astype(str).str.match(email_pattern, na=False)]
            if len(invalid_emails) > 0:
                warnings.append(f"Found {len(invalid_emails)} records with potentially invalid email formats")
        
        return {'errors': errors, 'warnings': warnings}



