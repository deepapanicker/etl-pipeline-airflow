"""
PostgreSQL Data Loader
Handles data loading to PostgreSQL databases
"""

import os
import logging
from typing import List, Dict, Any, Optional
import pandas as pd
from sqlalchemy import create_engine
from dotenv import load_dotenv

load_dotenv()

logger = logging.getLogger(__name__)


class PostgresLoader:
    """Load data to PostgreSQL database"""
    
    def __init__(self, connection_string: Optional[str] = None):
        """
        Initialize PostgreSQL loader
        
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
        host = os.getenv('TARGET_DB_HOST', 'localhost')
        port = os.getenv('TARGET_DB_PORT', '5432')
        database = os.getenv('TARGET_DB_NAME', 'target_db')
        user = os.getenv('TARGET_DB_USER', 'postgres')
        password = os.getenv('TARGET_DB_PASSWORD', '')
        
        return f"postgresql://{user}:{password}@{host}:{port}/{database}"
    
    def _get_engine(self):
        """Get or create database engine"""
        if self.engine is None:
            self.engine = create_engine(self.connection_string)
        return self.engine
    
    def load(
        self,
        data: List[Dict[str, Any]],
        target_table: str,
        load_mode: str = 'append',
        unique_key: Optional[str] = None,
        chunksize: int = 1000
    ) -> Dict[str, Any]:
        """
        Load data to PostgreSQL table
        
        Args:
            data: List of dictionaries containing data to load
            target_table: Name of target table
            load_mode: 'append', 'replace', or 'upsert'
            unique_key: Column name for upsert operations
            chunksize: Number of records to load at a time
            
        Returns:
            Dictionary with load results
        """
        try:
            if not data:
                logger.warning("No data to load")
                return {'records_loaded': 0, 'status': 'skipped'}
            
            engine = self._get_engine()
            df = pd.DataFrame(data)
            
            logger.info(f"Loading {len(df)} records to {target_table} using {load_mode} mode")
            
            if load_mode == 'append':
                df.to_sql(
                    target_table,
                    engine,
                    if_exists='append',
                    index=False,
                    chunksize=chunksize,
                    method='multi'
                )
                
            elif load_mode == 'replace':
                df.to_sql(
                    target_table,
                    engine,
                    if_exists='replace',
                    index=False,
                    chunksize=chunksize,
                    method='multi'
                )
                
            elif load_mode == 'upsert':
                if not unique_key:
                    raise ValueError("unique_key must be provided for upsert mode")
                self._upsert(df, target_table, unique_key, chunksize)
                
            else:
                raise ValueError(f"Unknown load_mode: {load_mode}")
            
            logger.info(f"Successfully loaded {len(df)} records")
            return {
                'records_loaded': len(df),
                'status': 'success',
                'table': target_table
            }
            
        except Exception as e:
            logger.error(f"Error loading data: {str(e)}")
            raise
    
    def _upsert(
        self,
        df: pd.DataFrame,
        table_name: str,
        unique_key: str,
        chunksize: int = 1000
    ):
        """Perform upsert operation (insert or update)"""
        from sqlalchemy import text
        
        engine = self._get_engine()
        
        # Get existing columns
        with engine.connect() as conn:
            result = conn.execute(text(f"SELECT * FROM {table_name} LIMIT 0"))
            columns = result.keys()
            column_list = ', '.join(columns)
        
        # Process in chunks
        for i in range(0, len(df), chunksize):
            chunk = df.iloc[i:i+chunksize]
            
            # Build upsert query
            values = []
            for _, row in chunk.iterrows():
                value_str = ', '.join([f"'{str(v)}'" if pd.notna(v) else 'NULL' for v in row.values])
                values.append(f"({value_str})")
            
            # PostgreSQL upsert using ON CONFLICT
            upsert_query = f"""
                INSERT INTO {table_name} ({column_list})
                VALUES {', '.join(values)}
                ON CONFLICT ({unique_key}) 
                DO UPDATE SET {', '.join([f"{col} = EXCLUDED.{col}" for col in columns if col != unique_key])}
            """
            
            with engine.connect() as conn:
                conn.execute(text(upsert_query))
                conn.commit()
        
        logger.info(f"Upserted {len(df)} records")



