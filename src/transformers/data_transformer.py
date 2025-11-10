"""
Data Transformer
Handles data transformation operations
"""

import logging
from typing import List, Dict, Any, Callable, Optional
import pandas as pd

logger = logging.getLogger(__name__)


class DataTransformer:
    """Transform data according to specified rules"""
    
    def __init__(self):
        """Initialize transformer with default transformations"""
        self.transformations = {
            'deduplicate': self._deduplicate,
            'clean_columns': self._clean_columns,
            'calculate_metrics': self._calculate_metrics,
            'validate_schema': self._validate_schema,
            'normalize': self._normalize,
            'enrich': self._enrich,
        }
    
    def transform(
        self,
        data: List[Dict[str, Any]],
        transformations: List[str],
        custom_transformations: Optional[List[Callable]] = None
    ) -> List[Dict[str, Any]]:
        """
        Apply transformations to data
        
        Args:
            data: List of dictionaries containing data
            transformations: List of transformation names to apply
            custom_transformations: Optional list of custom transformation functions
            
        Returns:
            Transformed data
        """
        try:
            df = pd.DataFrame(data)
            logger.info(f"Starting transformation of {len(df)} records")
            
            # Apply standard transformations
            for transformation in transformations:
                if transformation in self.transformations:
                    df = self.transformations[transformation](df)
                    logger.info(f"Applied transformation: {transformation}")
                else:
                    logger.warning(f"Unknown transformation: {transformation}")
            
            # Apply custom transformations
            if custom_transformations:
                for custom_transform in custom_transformations:
                    df = custom_transform(df)
            
            result = df.to_dict('records')
            logger.info(f"Transformation complete. {len(result)} records remaining")
            return result
            
        except Exception as e:
            logger.error(f"Error during transformation: {str(e)}")
            raise
    
    def _deduplicate(self, df: pd.DataFrame) -> pd.DataFrame:
        """Remove duplicate records"""
        initial_count = len(df)
        df = df.drop_duplicates()
        removed = initial_count - len(df)
        if removed > 0:
            logger.info(f"Removed {removed} duplicate records")
        return df
    
    def _clean_columns(self, df: pd.DataFrame) -> pd.DataFrame:
        """Clean column names and values"""
        # Clean column names
        df.columns = df.columns.str.strip().str.lower().str.replace(' ', '_')
        
        # Remove leading/trailing whitespace from string columns
        for col in df.select_dtypes(include=['object']).columns:
            df[col] = df[col].astype(str).str.strip()
            df[col] = df[col].replace('', None)
        
        return df
    
    def _calculate_metrics(self, df: pd.DataFrame) -> pd.DataFrame:
        """Calculate derived metrics"""
        # Example: Calculate total if price and quantity exist
        if 'price' in df.columns and 'quantity' in df.columns:
            df['total'] = df['price'] * df['quantity']
        
        # Example: Calculate age if birth_date exists
        if 'birth_date' in df.columns:
            df['birth_date'] = pd.to_datetime(df['birth_date'], errors='coerce')
            df['age'] = (pd.Timestamp.now() - df['birth_date']).dt.days // 365
        
        return df
    
    def _validate_schema(self, df: pd.DataFrame) -> pd.DataFrame:
        """Validate and fix data types"""
        # Convert date columns
        date_columns = [col for col in df.columns if 'date' in col.lower()]
        for col in date_columns:
            df[col] = pd.to_datetime(df[col], errors='coerce')
        
        # Convert numeric columns
        numeric_columns = [col for col in df.columns if col in ['price', 'quantity', 'amount', 'total']]
        for col in numeric_columns:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors='coerce')
        
        return df
    
    def _normalize(self, df: pd.DataFrame) -> pd.DataFrame:
        """Normalize data values"""
        # Example: Normalize email addresses
        if 'email' in df.columns:
            df['email'] = df['email'].astype(str).str.lower().str.strip()
        
        # Example: Normalize phone numbers
        if 'phone' in df.columns:
            df['phone'] = df['phone'].astype(str).str.replace(r'[^\d]', '', regex=True)
        
        return df
    
    def _enrich(self, df: pd.DataFrame) -> pd.DataFrame:
        """Enrich data with additional information"""
        # Add metadata
        df['processed_at'] = pd.Timestamp.now()
        df['record_count'] = len(df)
        
        return df

