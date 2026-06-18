#!/usr/bin/env python3
"""
Market Data Extraction Script

Extracts financial market data from popular data providers.
This is a common pattern in financial services pipelines.
"""

import argparse
import os
import sys
from datetime import datetime, timedelta
import pandas as pd
import requests
from typing import Dict, List
import boto3


class MarketDataExtractor:
    """Extract market data from various financial data providers"""
    
    def __init__(self):
        self.s3_client = boto3.client('s3')
        self.api_keys = {
            'alpha_vantage': os.getenv('ALPHA_VANTAGE_API_KEY'),
            'quandl': os.getenv('QUANDL_API_KEY'),
            'fred': os.getenv('FRED_API_KEY')
        }
    
    def extract_equity_prices(self, symbols: List[str], date: str) -> pd.DataFrame:
        """Extract equity prices from Alpha Vantage (popular free API)"""
        print(f"Extracting equity prices for {len(symbols)} symbols")
        
        results = []
        for symbol in symbols:
            try:
                # Alpha Vantage API call (most popular free financial API)
                url = "https://www.alphavantage.co/query"
                params = {
                    'function': 'TIME_SERIES_DAILY',
                    'symbol': symbol,
                    'apikey': self.api_keys['alpha_vantage'],
                    'outputsize': 'compact'
                }
                
                print(f"Fetching data for {symbol}")
                # In production, would implement rate limiting, retries, etc.
                
                # Mock data for demonstration
                mock_data = {
                    'symbol': symbol,
                    'date': date,
                    'open': 100.0 + hash(symbol) % 50,
                    'high': 105.0 + hash(symbol) % 50,
                    'low': 95.0 + hash(symbol) % 50,
                    'close': 102.0 + hash(symbol) % 50,
                    'volume': 1000000 + hash(symbol) % 500000
                }
                results.append(mock_data)
                
            except Exception as e:
                print(f"Error fetching data for {symbol}: {e}")
                continue
        
        return pd.DataFrame(results)
    
    def extract_economic_indicators(self, date: str) -> pd.DataFrame:
        """Extract economic indicators from FRED (Federal Reserve Economic Data)"""
        print("Extracting economic indicators from FRED")
        
        # Common economic indicators for risk assessment
        indicators = [
            'GDP',           # Gross Domestic Product
            'UNRATE',        # Unemployment Rate
            'FEDFUNDS',      # Federal Funds Rate
            'CPIAUCSL',      # Consumer Price Index
            'DGS10',         # 10-Year Treasury Rate
            'VIX',           # Volatility Index
        ]
        
        results = []
        for indicator in indicators:
            # Mock data for demonstration
            mock_data = {
                'indicator': indicator,
                'date': date,
                'value': 50.0 + hash(indicator) % 100,
                'source': 'FRED'
            }
            results.append(mock_data)
            print(f"Extracted {indicator}")
        
        return pd.DataFrame(results)
    
    def extract_fx_rates(self, date: str) -> pd.DataFrame:
        """Extract foreign exchange rates"""
        print("Extracting FX rates")
        
        # Major currency pairs for international business
        currency_pairs = [
            'EUR/USD', 'GBP/USD', 'USD/JPY', 'USD/CAD', 
            'AUD/USD', 'USD/CHF', 'USD/CNY'
        ]
        
        results = []
        for pair in currency_pairs:
            # Mock data for demonstration  
            mock_data = {
                'currency_pair': pair,
                'date': date,
                'rate': 1.0 + (hash(pair) % 1000) / 10000,
                'source': 'FX_API'
            }
            results.append(mock_data)
            print(f"Extracted {pair}")
        
        return pd.DataFrame(results)
    
    def upload_to_s3(self, df: pd.DataFrame, bucket: str, key: str):
        """Upload DataFrame to S3 as Parquet (most popular format)"""
        print(f"Uploading data to s3://{bucket}/{key}")
        
        # Convert to Parquet format (columnar, compressed, popular choice)
        parquet_buffer = df.to_parquet(index=False, engine='pyarrow')
        
        try:
            # In real implementation, would upload the actual file
            print(f"Would upload {len(df)} rows to S3")
            print(f"Data sample:\n{df.head()}")
            
        except Exception as e:
            print(f"Error uploading to S3: {e}")
            raise


def main():
    parser = argparse.ArgumentParser(description='Extract market data')
    parser.add_argument('--date', required=True, help='Date to extract data for (YYYY-MM-DD)')
    parser.add_argument('--output', required=True, help='S3 output path')
    
    args = parser.parse_args()
    
    # Validate date format
    try:
        datetime.strptime(args.date, '%Y-%m-%d')
    except ValueError:
        print("Error: Date must be in YYYY-MM-DD format")
        sys.exit(1)
    
    # Parse S3 output path
    if not args.output.startswith('s3://'):
        print("Error: Output must be an S3 path (s3://bucket/key)")
        sys.exit(1)
    
    bucket_key = args.output[5:].split('/', 1)
    bucket = bucket_key[0]
    key_prefix = bucket_key[1] if len(bucket_key) > 1 else ''
    
    # Initialize extractor
    extractor = MarketDataExtractor()
    
    # Extract different types of market data
    print(f"Starting market data extraction for {args.date}")
    
    # 1. Equity prices for major indices and stocks
    equity_symbols = ['SPY', 'QQQ', 'IWM', 'AAPL', 'MSFT', 'GOOGL', 'AMZN', 'TSLA']
    equity_data = extractor.extract_equity_prices(equity_symbols, args.date)
    
    if not equity_data.empty:
        equity_key = f"{key_prefix}/equity_prices/date={args.date}/equity_prices.parquet"
        extractor.upload_to_s3(equity_data, bucket, equity_key)
    
    # 2. Economic indicators
    econ_data = extractor.extract_economic_indicators(args.date)
    
    if not econ_data.empty:
        econ_key = f"{key_prefix}/economic_indicators/date={args.date}/indicators.parquet"
        extractor.upload_to_s3(econ_data, bucket, econ_key)
    
    # 3. FX rates
    fx_data = extractor.extract_fx_rates(args.date)
    
    if not fx_data.empty:
        fx_key = f"{key_prefix}/fx_rates/date={args.date}/fx_rates.parquet"
        extractor.upload_to_s3(fx_data, bucket, fx_key)
    
    print(f"Market data extraction completed for {args.date}")
    print(f"Total equity records: {len(equity_data)}")
    print(f"Total economic indicators: {len(econ_data)}")
    print(f"Total FX rates: {len(fx_data)}")


if __name__ == "__main__":
    main()
