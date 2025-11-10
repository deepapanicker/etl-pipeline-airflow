"""
Unit tests for PostgresLoader
"""

import pytest
from unittest.mock import Mock, patch
import pandas as pd
from src.loaders.postgres_loader import PostgresLoader


class TestPostgresLoader:
    """Test cases for PostgresLoader"""
    
    def setup_method(self):
        """Set up test fixtures"""
        self.config = {
            'host': 'localhost',
            'port': 5432,
            'database': 'test_db',
            'username': 'test_user',
            'password': 'test_pass'
        }
        self.loader = PostgresLoader(self.config)
        self.sample_data = pd.DataFrame({
            'id': [1, 2, 3],
            'name': ['Alice', 'Bob', 'Charlie']
        })
    
    @patch('src.loaders.postgres_loader.create_engine')
    def test_load_append(self, mock_create_engine):
        """Test loading data in append mode"""
        mock_engine = Mock()
        mock_create_engine.return_value = mock_engine
        
        result = self.loader.load(
            self.sample_data,
            'test_table',
            mode='append'
        )
        
        assert result['records_loaded'] == 3
        assert result['status'] == 'success'
    
    @patch('src.loaders.postgres_loader.create_engine')
    def test_load_replace(self, mock_create_engine):
        """Test loading data in replace mode"""
        mock_engine = Mock()
        mock_create_engine.return_value = mock_engine
        
        result = self.loader.load(
            self.sample_data,
            'test_table',
            mode='replace'
        )
        
        assert result['status'] == 'success'
    
    def test_load_empty_data(self):
        """Test loading empty dataframe"""
        empty_data = pd.DataFrame()
        result = self.loader.load(empty_data, 'test_table')
        assert result['status'] == 'skipped'


if __name__ == '__main__':
    pytest.main([__file__, '-v'])

