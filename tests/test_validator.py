"""
Unit tests for DataValidator
"""

import pytest
import pandas as pd
from src.validators.data_validator import DataValidator


class TestDataValidator:
    """Test cases for DataValidator"""
    
    def setup_method(self):
        """Set up test fixtures"""
        self.validator = DataValidator()
        self.valid_data = pd.DataFrame({
            'id': [1, 2, 3],
            'email': ['alice@test.com', 'bob@test.com', 'charlie@test.com'],
            'amount': [100.0, 200.0, 300.0]
        })
        self.invalid_data = pd.DataFrame({
            'id': [1, None, 3],
            'email': ['invalid-email', 'bob@test.com', None],
            'amount': [-100.0, 200.0, None]
        })
    
    def test_validate_not_null(self):
        """Test not null validation"""
        result = self.validator.validate_not_null(self.valid_data, ['id'])
        assert result['passed'] is True
        
        result = self.validator.validate_not_null(self.invalid_data, ['id'])
        assert result['passed'] is False
        assert len(result['errors']) > 0
    
    def test_validate_email_format(self):
        """Test email format validation"""
        result = self.validator.validate_email_format(self.valid_data, 'email')
        assert result['passed'] is True
        
        result = self.validator.validate_email_format(self.invalid_data, 'email')
        assert result['passed'] is False
    
    def test_validate_range(self):
        """Test range validation"""
        result = self.validator.validate_range(
            self.valid_data,
            'amount',
            min_value=0,
            max_value=1000
        )
        assert result['passed'] is True
        
        result = self.validator.validate_range(
            self.invalid_data,
            'amount',
            min_value=0
        )
        assert result['passed'] is False


if __name__ == '__main__':
    pytest.main([__file__, '-v'])

