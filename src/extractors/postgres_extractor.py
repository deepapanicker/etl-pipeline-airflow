"""
PostgreSQL Data Extractor
Handles data extraction from PostgreSQL databases
"""

import os
import logging
from typing import List, Dict, Any, Optional
import pandas as pd
from sqlalchemy import create_engine, text
from dotenv import load_dotenv

load_dotenv()

logger = logging.getLogger(__name__)


class PostgresExtractor:
    """Extract data from PostgreSQL database"""
    
    def __init__(self, connection_string: Optional[str] = None):
        """
        Initialize PostgreSQL extractor
        
        Args:
            connection_string: Database connection string. If None, uses environment variables
        """
        if connection_string:
            self.connection_string = connection_string
        else:
            self.connection_string = self._build_connection_string()
        
        self.engine = None
    
    def _build_connection_string(self) -> str:
        """Build connection string from environment variables"""
        host = os.getenv('SOURCE_DB_HOST', 'localhost')
        port = os.getenv('SOURCE_DB_PORT', '5432')
        database = os.getenv('SOURCE_DB_NAME', 'source_db')
        user = os.getenv('SOURCE_DB_USER', 'postgres')
        password = os.getenv('SOURCE_DB_PASSWORD', '')
        
        return f"postgresql://{user}:{password}@{host}:{port}/{database}"
    
    def _get_engine(self):
        """Get or create database engine"""
        if self.engine is None:
            self.engine = create_engine(self.connection_string)
        return self.engine
    
    def extract(
        self,
        table_name: Optional[str] = None,
        query: Optional[str] = None,
        params: Optional[Dict[str, Any]] = None,
        chunksize: int = 10000
    ) -> List[Dict[str, Any]]:
        """
        Extract data from PostgreSQL
        
        Args:
            table_name: Name of table to extract from
            query: Custom SQL query to execute
            params: Query parameters
            chunksize: Number of rows to process at a time
            
        Returns:
            List of dictionaries containing extracted data
        """
        try:
            engine = self._get_engine()
            
            if query:
                sql_query = text(query)
            elif table_name:
                sql_query = text(f"SELECT * FROM {table_name}")
            else:
                raise ValueError("Either table_name or query must be provided")
            
            logger.info(f"Extracting data with query: {sql_query}")
            
            # Use pandas for efficient data extraction
            df = pd.read_sql(
                sql_query,
                engine,
                params=params,
                chunksize=chunksize if chunksize else None
            )
            
            # Convert chunks to list of dictionaries
            if isinstance(df, pd.io.sql.SQLTable):
                data = df.to_dict('records')
            else:
                data = []
                for chunk in df:
                    data.extend(chunk.to_dict('records'))
            
            logger.info(f"Successfully extracted {len(data)} records")
            return data
            
        except Exception as e:
            logger.error(f"Error extracting data: {str(e)}")
            raise
    
    def extract_to_dataframe(
        self,
        table_name: Optional[str] = None,
        query: Optional[str] = None,
        params: Optional[Dict[str, Any]] = None
    ) -> pd.DataFrame:
        """
        Extract data to pandas DataFrame
        
        Args:
            table_name: Name of table to extract from
            query: Custom SQL query to execute
            params: Query parameters
            
        Returns:
            pandas DataFrame
        """
        try:
            engine = self._get_engine()
            
            if query:
                sql_query = text(query)
            elif table_name:
                sql_query = text(f"SELECT * FROM {table_name}")
            else:
                raise ValueError("Either table_name or query must be provided")
            
            df = pd.read_sql(sql_query, engine, params=params)
            logger.info(f"Extracted {len(df)} records to DataFrame")
            return df
            
        except Exception as e:
            logger.error(f"Error extracting to DataFrame: {str(e)}")
            raise
    
    def get_table_schema(self, table_name: str) -> Dict[str, str]:
        """
        Get schema information for a table
        
        Args:
            table_name: Name of the table
            
        Returns:
            Dictionary mapping column names to data types
        """
        try:
            engine = self._get_engine()
            query = text(f"""
                SELECT column_name, data_type 
                FROM information_schema.columns 
                WHERE table_name = '{table_name}'
            """)
            
            df = pd.read_sql(query, engine)
            schema = dict(zip(df['column_name'], df['data_type']))
            return schema
            
        except Exception as e:
            logger.error(f"Error getting table schema: {str(e)}")
            raise



