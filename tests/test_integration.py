"""
Integration tests for ETL pipeline
"""

import pytest
from unittest.mock import Mock, patch
import pandas as pd
from src.extractors.postgres_extractor import PostgresExtractor
from src.transformers.data_transformer import DataTransformer
from src.loaders.postgres_loader import PostgresLoader
from src.validators.data_validator import DataValidator


class TestETLPipeline:
    """Integration tests for complete ETL pipeline"""
    
    def setup_method(self):
        """Set up test fixtures"""
        self.db_config = {
            'host': 'localhost',
            'port': 5432,
            'database': 'test_db',
            'username': 'test_user',
            'password': 'test_pass'
        }
        
        self.extractor = PostgresExtractor(self.db_config)
        self.transformer = DataTransformer()
        self.loader = PostgresLoader(self.db_config)
        self.validator = DataValidator()
    
    @patch('src.extractors.postgres_extractor.create_engine')
    @patch('src.loaders.postgres_loader.create_engine')
    def test_complete_pipeline(self, mock_load_engine, mock_extract_engine):
        """Test complete ETL pipeline flow"""
        # Mock extract
        mock_data = pd.DataFrame({
            'customer_id': [1, 2, 2],
            'email': ['ALICE@TEST.COM', 'bob@test.com', 'BOB@TEST.COM'],
            'amount': [100.0, 200.0, 200.0]
        })
        
        with patch.object(self.extractor, 'extract_table', return_value=mock_data):
            # Extract
            raw_data = self.extractor.extract_table('customers')
            assert len(raw_data) == 3
            
            # Transform
            transformed = self.transformer.normalize_emails(raw_data, 'email')
            transformed = self.transformer.deduplicate(transformed, ['customer_id'])
            assert len(transformed) == 2
            
            # Validate
            validation_result = self.validator.validate_not_null(transformed, ['customer_id'])
            assert validation_result['passed'] is True
            
            # Load
            load_result = self.loader.load(transformed, 'target_table', mode='append')
            assert load_result['status'] == 'success'
            assert load_result['records_loaded'] == 2


if __name__ == '__main__':
    pytest.main([__file__, '-v'])

