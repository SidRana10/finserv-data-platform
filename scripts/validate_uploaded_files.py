#!/usr/bin/env python3
"""
File Upload Validation Script

Most common pattern for processing uploaded CSV/Excel files in financial institutions.
Includes comprehensive validation, security scanning, and data quality checks.
"""

import argparse
import os
import sys
import pandas as pd
import numpy as np
from pathlib import Path
import json
import hashlib
import boto3
from datetime import datetime
import chardet
import logging

# Setup logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


class FileUploadValidator:
    """
    Validates uploaded files for financial data processing
    Most common validation patterns for manual data uploads
    """
    
    def __init__(self, validation_rules_path):
        self.s3_client = boto3.client('s3')
        self.load_validation_rules(validation_rules_path)
        self.processing_summary = {
            'files_processed': 0,
            'files_valid': 0,
            'files_rejected': 0,
            'total_records': 0,
            'errors': []
        }
    
    def load_validation_rules(self, rules_path):
        """Load validation rules from JSON config"""
        try:
            with open(rules_path, 'r') as f:
                self.validation_rules = json.load(f)
            logger.info(f"Loaded validation rules from {rules_path}")
        except FileNotFoundError:
            # Default validation rules for financial data
            self.validation_rules = {
                "max_file_size_mb": 100,
                "allowed_extensions": [".csv", ".xlsx", ".xls"],
                "max_records": 50000,
                "required_columns": {
                    "credit_data": ["customer_id", "credit_score", "application_date"],
                    "transaction_data": ["customer_id", "amount", "transaction_date"],
                    "demographic_data": ["customer_id", "name", "address"]
                },
                "data_types": {
                    "customer_id": "string",
                    "credit_score": "int",
                    "amount": "float",
                    "application_date": "date",
                    "transaction_date": "date"
                },
                "value_ranges": {
                    "credit_score": {"min": 300, "max": 850},
                    "amount": {"min": -1000000, "max": 1000000}
                },
                "patterns": {
                    "customer_id": "^[A-Z]{4}[0-9]{6}$",
                    "email": "^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\\.[a-zA-Z]{2,}$"
                }
            }
            logger.warning("Using default validation rules")
    
    def security_scan(self, file_path):
        """
        Security scanning for uploaded files
        Most common security checks for financial institutions
        """
        logger.info(f"Running security scan on {file_path}")
        
        security_issues = []
        
        # 1. File size check (prevent DoS)
        file_size_mb = os.path.getsize(file_path) / (1024 * 1024)
        if file_size_mb > self.validation_rules["max_file_size_mb"]:
            security_issues.append(f"File size ({file_size_mb:.1f}MB) exceeds limit ({self.validation_rules['max_file_size_mb']}MB)")
        
        # 2. File extension check
        file_ext = Path(file_path).suffix.lower()
        if file_ext not in self.validation_rules["allowed_extensions"]:
            security_issues.append(f"File extension {file_ext} not allowed")
        
        # 3. Content type validation (prevent executable uploads)
        try:
            with open(file_path, 'rb') as f:
                header = f.read(1024)
                
            # Check for executable signatures (common security pattern)
            executable_signatures = [
                b'\x4d\x5a',  # PE executable
                b'\x7f\x45\x4c\x46',  # ELF executable  
                b'\xfe\xed\xfa\xce',  # Mach-O executable
            ]
            
            for sig in executable_signatures:
                if header.startswith(sig):
                    security_issues.append("File appears to be an executable")
                    break
                    
        except Exception as e:
            security_issues.append(f"Could not scan file content: {e}")
        
        # 4. Encoding detection (prevent encoding attacks)
        try:
            with open(file_path, 'rb') as f:
                raw_data = f.read(10000)  # Sample first 10KB
                
            encoding_result = chardet.detect(raw_data)
            if encoding_result['confidence'] < 0.7:
                security_issues.append(f"Suspicious encoding detected: {encoding_result}")
                
        except Exception as e:
            security_issues.append(f"Encoding detection failed: {e}")
        
        return security_issues
    
    def validate_data_structure(self, df, file_type):
        """
        Validate data structure and content
        Most common data validation patterns
        """
        validation_errors = []
        
        # 1. Record count validation
        record_count = len(df)
        if record_count > self.validation_rules["max_records"]:
            validation_errors.append(f"Too many records: {record_count} > {self.validation_rules['max_records']}")
        
        if record_count == 0:
            validation_errors.append("File contains no data records")
        
        # 2. Required columns check
        if file_type in self.validation_rules["required_columns"]:
            required_cols = self.validation_rules["required_columns"][file_type]
            missing_cols = set(required_cols) - set(df.columns)
            if missing_cols:
                validation_errors.append(f"Missing required columns: {missing_cols}")
        
        # 3. Data type validation
        for col in df.columns:
            if col in self.validation_rules["data_types"]:
                expected_type = self.validation_rules["data_types"][col]
                
                if expected_type == "int":
                    non_numeric = df[~pd.to_numeric(df[col], errors='coerce').notna()].index
                    if len(non_numeric) > 0:
                        validation_errors.append(f"Column {col}: {len(non_numeric)} non-integer values")
                
                elif expected_type == "float":
                    non_numeric = df[~pd.to_numeric(df[col], errors='coerce').notna()].index
                    if len(non_numeric) > 0:
                        validation_errors.append(f"Column {col}: {len(non_numeric)} non-numeric values")
                
                elif expected_type == "date":
                    try:
                        pd.to_datetime(df[col], errors='coerce')
                    except:
                        validation_errors.append(f"Column {col}: Invalid date format")
        
        # 4. Value range validation
        for col in df.columns:
            if col in self.validation_rules["value_ranges"]:
                range_def = self.validation_rules["value_ranges"][col]
                numeric_col = pd.to_numeric(df[col], errors='coerce')
                
                if "min" in range_def:
                    below_min = numeric_col[numeric_col < range_def["min"]].count()
                    if below_min > 0:
                        validation_errors.append(f"Column {col}: {below_min} values below minimum {range_def['min']}")
                
                if "max" in range_def:
                    above_max = numeric_col[numeric_col > range_def["max"]].count()
                    if above_max > 0:
                        validation_errors.append(f"Column {col}: {above_max} values above maximum {range_def['max']}")
        
        # 5. Pattern validation (common for IDs, emails, etc.)
        for col in df.columns:
            if col in self.validation_rules["patterns"]:
                pattern = self.validation_rules["patterns"][col]
                invalid_count = df[~df[col].astype(str).str.match(pattern, na=False)].shape[0]
                if invalid_count > 0:
                    validation_errors.append(f"Column {col}: {invalid_count} values don't match pattern {pattern}")
        
        return validation_errors
    
    def detect_file_type(self, df, filename):
        """
        Detect file type based on columns
        Common pattern for automatic file classification
        """
        filename_lower = filename.lower()
        
        # Check based on filename
        if any(keyword in filename_lower for keyword in ['credit', 'score', 'bureau']):
            return 'credit_data'
        elif any(keyword in filename_lower for keyword in ['transaction', 'payment', 'transfer']):
            return 'transaction_data'
        elif any(keyword in filename_lower for keyword in ['customer', 'demographic', 'profile']):
            return 'demographic_data'
        
        # Check based on columns
        if set(['customer_id', 'credit_score']).issubset(df.columns):
            return 'credit_data'
        elif set(['customer_id', 'amount', 'transaction_date']).issubset(df.columns):
            return 'transaction_data'
        elif set(['customer_id', 'name']).issubset(df.columns):
            return 'demographic_data'
        
        return 'unknown'
    
    def data_quality_assessment(self, df):
        """
        Assess data quality metrics
        Common pattern for data profiling
        """
        quality_metrics = {
            'total_records': len(df),
            'total_columns': len(df.columns),
            'missing_data_percentage': (df.isnull().sum().sum() / (len(df) * len(df.columns))) * 100,
            'duplicate_records': df.duplicated().sum(),
            'columns_with_nulls': df.isnull().any().sum(),
            'numeric_columns': df.select_dtypes(include=[np.number]).shape[1],
            'text_columns': df.select_dtypes(include=['object']).shape[1]
        }
        
        # Column-level quality metrics
        column_quality = {}
        for col in df.columns:
            column_quality[col] = {
                'null_count': df[col].isnull().sum(),
                'null_percentage': (df[col].isnull().sum() / len(df)) * 100,
                'unique_values': df[col].nunique(),
                'data_type': str(df[col].dtype)
            }
        
        quality_metrics['column_quality'] = column_quality
        return quality_metrics
    
    def process_file(self, file_path, output_dir):
        """
        Process a single uploaded file
        Main validation workflow
        """
        filename = os.path.basename(file_path)
        logger.info(f"Processing file: {filename}")
        
        try:
            # 1. Security scan
            security_issues = self.security_scan(file_path)
            if security_issues:
                logger.error(f"Security issues found in {filename}: {security_issues}")
                self.processing_summary['files_rejected'] += 1
                self.processing_summary['errors'].extend(security_issues)
                return False
            
            # 2. Load data
            file_ext = Path(file_path).suffix.lower()
            if file_ext == '.csv':
                df = pd.read_csv(file_path)
            elif file_ext in ['.xlsx', '.xls']:
                df = pd.read_excel(file_path)
            else:
                raise ValueError(f"Unsupported file format: {file_ext}")
            
            logger.info(f"Loaded {len(df)} records from {filename}")
            
            # 3. Detect file type
            file_type = self.detect_file_type(df, filename)
            logger.info(f"Detected file type: {file_type}")
            
            # 4. Data structure validation
            validation_errors = self.validate_data_structure(df, file_type)
            if validation_errors:
                logger.error(f"Validation errors in {filename}: {validation_errors}")
                self.processing_summary['files_rejected'] += 1
                self.processing_summary['errors'].extend(validation_errors)
                return False
            
            # 5. Data quality assessment
            quality_metrics = self.data_quality_assessment(df)
            logger.info(f"Data quality score: {100 - quality_metrics['missing_data_percentage']:.1f}%")
            
            # 6. Add metadata columns (common pattern)
            df['upload_filename'] = filename
            df['upload_timestamp'] = datetime.now()
            df['file_hash'] = self.calculate_file_hash(file_path)
            df['validation_status'] = 'VALID'
            df['file_type_detected'] = file_type
            
            # 7. Save to output directory
            output_filename = f"validated_{filename.replace(' ', '_')}"
            if file_ext == '.csv':
                output_path = os.path.join(output_dir, output_filename)
                df.to_csv(output_path, index=False)
            else:
                output_path = os.path.join(output_dir, output_filename.replace(file_ext, '.csv'))
                df.to_csv(output_path, index=False)
            
            # 8. Generate metadata file
            metadata = {
                'original_filename': filename,
                'processed_filename': output_filename,
                'file_type': file_type,
                'record_count': len(df),
                'column_count': len(df.columns),
                'quality_metrics': quality_metrics,
                'processing_timestamp': datetime.now().isoformat(),
                'validation_status': 'PASSED'
            }
            
            metadata_path = os.path.join(output_dir, f"{output_filename}_metadata.json")
            with open(metadata_path, 'w') as f:
                json.dump(metadata, f, indent=2, default=str)
            
            # Update summary
            self.processing_summary['files_processed'] += 1
            self.processing_summary['files_valid'] += 1
            self.processing_summary['total_records'] += len(df)
            
            logger.info(f"Successfully processed {filename}")
            return True
            
        except Exception as e:
            logger.error(f"Error processing {filename}: {e}")
            self.processing_summary['files_rejected'] += 1
            self.processing_summary['errors'].append(f"{filename}: {str(e)}")
            return False
    
    def calculate_file_hash(self, file_path):
        """Calculate SHA256 hash for file integrity"""
        sha256_hash = hashlib.sha256()
        with open(file_path, "rb") as f:
            for chunk in iter(lambda: f.read(4096), b""):
                sha256_hash.update(chunk)
        return sha256_hash.hexdigest()
    
    def upload_to_s3(self, local_dir, s3_path):
        """
        Upload validated files to S3
        Common pattern for cloud storage
        """
        if not s3_path.startswith('s3://'):
            logger.error("S3 path must start with s3://")
            return False
        
        bucket_key = s3_path[5:].split('/', 1)
        bucket = bucket_key[0]
        key_prefix = bucket_key[1] if len(bucket_key) > 1 else ''
        
        uploaded_files = []
        
        for file_path in Path(local_dir).glob('*'):
            if file_path.is_file():
                s3_key = f"{key_prefix}/{file_path.name}" if key_prefix else file_path.name
                
                try:
                    self.s3_client.upload_file(str(file_path), bucket, s3_key)
                    uploaded_files.append(s3_key)
                    logger.info(f"Uploaded {file_path.name} to s3://{bucket}/{s3_key}")
                except Exception as e:
                    logger.error(f"Failed to upload {file_path.name}: {e}")
        
        return uploaded_files


def main():
    parser = argparse.ArgumentParser(description='Validate uploaded files for financial data processing')
    parser.add_argument('--input-dir', required=True, help='Directory containing uploaded files')
    parser.add_argument('--output-dir', required=True, help='Directory for validated files')
    parser.add_argument('--validation-rules', help='Path to validation rules JSON file')
    parser.add_argument('--s3-upload', help='S3 path for uploading validated files (optional)')
    
    args = parser.parse_args()
    
    # Validate input directory
    if not os.path.exists(args.input_dir):
        logger.error(f"Input directory does not exist: {args.input_dir}")
        sys.exit(1)
    
    # Create output directory
    os.makedirs(args.output_dir, exist_ok=True)
    
    # Initialize validator
    validator = FileUploadValidator(args.validation_rules)
    
    # Process all files in input directory
    input_files = list(Path(args.input_dir).glob('*.*'))
    logger.info(f"Found {len(input_files)} files to process")
    
    for file_path in input_files:
        if file_path.is_file():
            validator.process_file(str(file_path), args.output_dir)
    
    # Generate processing summary
    summary = validator.processing_summary
    summary['processing_timestamp'] = datetime.now().isoformat()
    
    summary_path = os.path.join(args.output_dir, 'processing_summary.json')
    with open(summary_path, 'w') as f:
        json.dump(summary, f, indent=2, default=str)
    
    # Upload to S3 if specified
    if args.s3_upload:
        logger.info(f"Uploading validated files to {args.s3_upload}")
        validator.upload_to_s3(args.output_dir, args.s3_upload)
    
    # Print summary
    print("\n=== File Upload Processing Summary ===")
    print(f"Files processed: {summary['files_processed']}")
    print(f"Files valid: {summary['files_valid']}")
    print(f"Files rejected: {summary['files_rejected']}")
    print(f"Total records: {summary['total_records']:,}")
    
    if summary['errors']:
        print(f"\nErrors encountered:")
        for error in summary['errors']:
            print(f"  - {error}")
    
    # Exit with appropriate code
    if summary['files_rejected'] > 0:
        sys.exit(1)
    else:
        sys.exit(0)


if __name__ == "__main__":
    main()
