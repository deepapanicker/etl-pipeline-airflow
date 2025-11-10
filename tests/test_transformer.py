"""
Unit tests for DataTransformer
"""

import pytest
import pandas as pd
from src.transformers.data_transformer import DataTransformer


class TestDataTransformer:
    """Test cases for DataTransformer"""
    
    def setup_method(self):
        """Set up test fixtures"""
        self.transformer = DataTransformer()
        self.sample_data = pd.DataFrame({
            'customer_id': [1, 2, 3],
            'email': ['ALICE@TEST.COM', 'bob@test.com', 'CHARLIE@TEST.COM'],
            'amount': [100.5, 200.75, 300.0]
        })
    
    def test_normalize_emails(self):
        """Test email normalization"""
        result = self.transformer.normalize_emails(self.sample_data, 'email')
        assert result['email'].iloc[0] == 'alice@test.com'
        assert result['email'].iloc[1] == 'bob@test.com'
    
    def test_clean_strings(self):
        """Test string cleaning"""
        data = pd.DataFrame({
            'name': ['  Alice  ', 'Bob\n', '\tCharlie']
        })
        result = self.transformer.clean_strings(data, ['name'])
        assert result['name'].iloc[0] == 'Alice'
        assert result['name'].iloc[1] == 'Bob'
    
    def test_deduplicate(self):
        """Test deduplication"""
        data = pd.DataFrame({
            'id': [1, 2, 2, 3],
            'name': ['A', 'B', 'B', 'C']
        })
        result = self.transformer.deduplicate(data, ['id'])
        assert len(result) == 3
        assert result['id'].nunique() == 3


if __name__ == '__main__':
    pytest.main([__file__, '-v'])

