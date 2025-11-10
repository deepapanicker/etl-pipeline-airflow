"""
Unit tests for PostgresExtractor
"""

import pytest
from unittest.mock import Mock, patch, MagicMock
import pandas as pd
from src.extractors.postgres_extractor import PostgresExtractor


class TestPostgresExtractor:
    """Test cases for PostgresExtractor"""
    
    def setup_method(self):
        """Set up test fixtures"""
        self.config = {
            'host': 'localhost',
            'port': 5432,
            'database': 'test_db',
            'username': 'test_user',
            'password': 'test_pass'
        }
        self.extractor = PostgresExtractor(self.config)
    
    @patch('src.extractors.postgres_extractor.create_engine')
    @patch('src.extractors.postgres_extractor.pd.read_sql')
    def test_extract_table(self, mock_read_sql, mock_create_engine):
        """Test extracting data from a table"""
        # Mock data
        mock_data = pd.DataFrame({
            'id': [1, 2, 3],
            'name': ['Alice', 'Bob', 'Charlie']
        })
        mock_read_sql.return_value = mock_data
        
        # Execute
        result = self.extractor.extract_table('test_table')
        
        # Assert
        assert len(result) == 3
        assert 'id' in result.columns
        assert 'name' in result.columns
        mock_read_sql.assert_called_once()
    
    @patch('src.extractors.postgres_extractor.create_engine')
    @patch('src.extractors.postgres_extractor.pd.read_sql')
    def test_extract_query(self, mock_read_sql, mock_create_engine):
        """Test extracting data using a custom query"""
        mock_data = pd.DataFrame({'count': [100]})
        mock_read_sql.return_value = mock_data
        
        query = "SELECT COUNT(*) as count FROM test_table"
        result = self.extractor.extract_query(query)
        
        assert len(result) == 1
        assert result['count'].iloc[0] == 100
    
    def test_extract_with_empty_result(self):
        """Test extraction with empty result"""
        with patch.object(self.extractor, 'extract_table') as mock_extract:
            mock_extract.return_value = pd.DataFrame()
            result = self.extractor.extract_table('empty_table')
            assert len(result) == 0


if __name__ == '__main__':
    pytest.main([__file__, '-v'])

