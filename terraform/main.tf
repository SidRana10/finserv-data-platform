# Terraform Infrastructure as Code
# Most popular IaC tool for data pipeline infrastructure

terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.28"
    }
  }
  
  # Most popular pattern: Remote state in S3
  backend "s3" {
    bucket = "financial-pipeline-terraform-state"
    key    = "prod/terraform.tfstate"
    region = "us-east-1"
    
    # State locking with DynamoDB (most popular pattern)
    dynamodb_table = "terraform-state-lock"
    encrypt        = true
  }
}

# Configure providers
provider "aws" {
  region = var.aws_region
  
  default_tags {
    tags = {
      Project     = "financial-data-pipeline"
      Environment = var.environment
      ManagedBy   = "terraform"
    }
  }
}

provider "databricks" {
  host  = var.databricks_host
  token = var.databricks_token
}

# ============================================================================
# S3 DATA LAKE (Most Popular Data Lake Storage)
# ============================================================================

resource "aws_s3_bucket" "data_lake" {
  bucket = "financial-data-lake-${var.environment}"
}

resource "aws_s3_bucket_versioning" "data_lake_versioning" {
  bucket = aws_s3_bucket.data_lake.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_encryption" "data_lake_encryption" {
  bucket = aws_s3_bucket.data_lake.id

  server_side_encryption_configuration {
    rule {
      apply_server_side_encryption_by_default {
        kms_master_key_id = aws_kms_key.data_encryption.arn
        sse_algorithm     = "aws:kms"
      }
    }
  }
}

# Data lake folder structure (most common pattern)
resource "aws_s3_object" "data_lake_folders" {
  for_each = toset([
    "raw/credit_bureau/",
    "raw/sftp_files/", 
    "raw/manual_uploads/",
    "raw/open_banking/",
    "raw/market_data/",
    "staging/",
    "processed/",
    "archive/"
  ])
  
  bucket = aws_s3_bucket.data_lake.id
  key    = each.value
}

# ============================================================================
# KMS ENCRYPTION (Most Popular for Financial Data)
# ============================================================================

resource "aws_kms_key" "data_encryption" {
  description             = "KMS key for financial data encryption"
  deletion_window_in_days = 7
  
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "Enable IAM User Permissions"
        Effect = "Allow"
        Principal = {
          AWS = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:root"
        }
        Action   = "kms:*"
        Resource = "*"
      }
    ]
  })
}

resource "aws_kms_alias" "data_encryption_alias" {
  name          = "alias/financial-data-encryption"
  target_key_id = aws_kms_key.data_encryption.key_id
}

# ============================================================================
# MANAGED AIRFLOW (MWAA - Most Popular for AWS)
# ============================================================================

resource "aws_s3_bucket" "airflow" {
  bucket = "financial-airflow-${var.environment}"
}

resource "aws_s3_bucket_versioning" "airflow_versioning" {
  bucket = aws_s3_bucket.airflow.id
  versioning_configuration {
    status = "Enabled"
  }
}

# Airflow DAGs, plugins, requirements
resource "aws_s3_object" "airflow_folders" {
  for_each = toset(["dags/", "plugins/", "requirements/"])
  
  bucket = aws_s3_bucket.airflow.id
  key    = each.value
}

resource "aws_mwaa_environment" "airflow" {
  name = "financial-data-pipeline-${var.environment}"
  
  airflow_configuration_options = {
    "core.default_timezone"                           = "UTC"
    "core.load_examples"                              = "False"
    "webserver.expose_config"                         = "True"
    "logging.logging_level"                           = "INFO"
    "scheduler.catchup_by_default"                    = "False"
    "scheduler.dag_dir_list_interval"                 = "300"
    "core.dag_concurrency"                           = "16"
    "core.parallelism"                               = "32"
    "core.max_active_runs_per_dag"                   = "1"
  }
  
  dag_s3_path         = "dags/"
  plugins_s3_path     = "plugins/"
  requirements_s3_path = "requirements/requirements.txt"
  
  source_bucket_arn = aws_s3_bucket.airflow.arn
  
  execution_role_arn = aws_iam_role.airflow_execution.arn
  
  network_configuration {
    security_group_ids = [aws_security_group.airflow.id]
    subnet_ids         = aws_subnet.private[*].id
  }
  
  logging_configuration {
    dag_processing_logs {
      enabled   = true
      log_level = "INFO"
    }
    
    scheduler_logs {
      enabled   = true
      log_level = "INFO"
    }
    
    task_logs {
      enabled   = true
      log_level = "INFO"
    }
    
    webserver_logs {
      enabled   = true
      log_level = "INFO"
    }
    
    worker_logs {
      enabled   = true
      log_level = "INFO"
    }
  }
}

# ============================================================================
# VPC NETWORKING (Most Popular Security Pattern)
# ============================================================================

resource "aws_vpc" "main" {
  cidr_block           = "10.0.0.0/16"
  enable_dns_hostnames = true
  enable_dns_support   = true
  
  tags = {
    Name = "financial-pipeline-vpc"
  }
}

resource "aws_subnet" "private" {
  count = 2
  
  vpc_id            = aws_vpc.main.id
  cidr_block        = "10.0.${count.index + 1}.0/24"
  availability_zone = data.aws_availability_zones.available.names[count.index]
  
  tags = {
    Name = "financial-pipeline-private-${count.index + 1}"
  }
}

resource "aws_subnet" "public" {
  count = 2
  
  vpc_id                  = aws_vpc.main.id
  cidr_block              = "10.0.${count.index + 10}.0/24"
  availability_zone       = data.aws_availability_zones.available.names[count.index]
  map_public_ip_on_launch = true
  
  tags = {
    Name = "financial-pipeline-public-${count.index + 1}"
  }
}

resource "aws_internet_gateway" "main" {
  vpc_id = aws_vpc.main.id
  
  tags = {
    Name = "financial-pipeline-igw"
  }
}

resource "aws_nat_gateway" "main" {
  count = 2
  
  allocation_id = aws_eip.nat[count.index].id
  subnet_id     = aws_subnet.public[count.index].id
  
  tags = {
    Name = "financial-pipeline-nat-${count.index + 1}"
  }
}

resource "aws_eip" "nat" {
  count = 2
  
  domain = "vpc"
  
  tags = {
    Name = "financial-pipeline-nat-eip-${count.index + 1}"
  }
}

# ============================================================================
# SECURITY GROUPS (Most Popular Security Pattern)
# ============================================================================

resource "aws_security_group" "airflow" {
  name_prefix = "airflow-"
  vpc_id      = aws_vpc.main.id
  
  ingress {
    from_port   = 443
    to_port     = 443
    protocol    = "tcp"
    cidr_blocks = ["10.0.0.0/16"]
  }
  
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
  
  tags = {
    Name = "airflow-security-group"
  }
}

resource "aws_security_group" "databricks" {
  name_prefix = "databricks-"
  vpc_id      = aws_vpc.main.id
  
  ingress {
    from_port = 0
    to_port   = 65535
    protocol  = "tcp"
    self      = true
  }
  
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
  
  tags = {
    Name = "databricks-security-group"
  }
}

# ============================================================================
# IAM ROLES AND POLICIES (Most Popular Access Pattern)
# ============================================================================

resource "aws_iam_role" "airflow_execution" {
  name = "financial-airflow-execution-role"
  
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Action = "sts:AssumeRole"
        Effect = "Allow"
        Principal = {
          Service = "airflow.amazonaws.com"
        }
      }
    ]
  })
}

resource "aws_iam_policy" "airflow_execution" {
  name = "financial-airflow-execution-policy"
  
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:PutObject",
          "s3:DeleteObject",
          "s3:ListBucket"
        ]
        Resource = [
          aws_s3_bucket.data_lake.arn,
          "${aws_s3_bucket.data_lake.arn}/*",
          aws_s3_bucket.airflow.arn,
          "${aws_s3_bucket.airflow.arn}/*"
        ]
      },
      {
        Effect = "Allow"
        Action = [
          "kms:Decrypt",
          "kms:GenerateDataKey"
        ]
        Resource = aws_kms_key.data_encryption.arn
      },
      {
        Effect = "Allow"
        Action = [
          "logs:CreateLogGroup",
          "logs:CreateLogStream",
          "logs:PutLogEvents"
        ]
        Resource = "*"
      }
    ]
  })
}

resource "aws_iam_role_policy_attachment" "airflow_execution" {
  role       = aws_iam_role.airflow_execution.name
  policy_arn = aws_iam_policy.airflow_execution.arn
}

# ============================================================================
# DATABRICKS WORKSPACE (Most Popular for Unified Analytics)
# ============================================================================

resource "databricks_workspace" "main" {
  account_id     = var.databricks_account_id
  workspace_name = "financial-data-pipeline-${var.environment}"
  deployment_name = "financial-pipeline"
  aws_region     = var.aws_region
  
  credentials_id           = databricks_mws_credentials.main.credentials_id
  storage_configuration_id = databricks_mws_storage_configurations.main.storage_configuration_id
  network_id              = databricks_mws_networks.main.network_id
}

resource "databricks_cluster" "main" {
  cluster_name            = "financial-pipeline-cluster"
  spark_version           = "13.3.x-scala2.12"
  node_type_id           = "i3.xlarge"
  driver_node_type_id    = "i3.xlarge"
  num_workers            = 2
  
  autotermination_minutes = 60
  
  spark_conf = {
    "spark.databricks.delta.preview.enabled"                = "true"
    "spark.sql.adaptive.enabled"                           = "true"
    "spark.sql.adaptive.coalescePartitions.enabled"        = "true"
    "spark.databricks.cluster.profile"                     = "singleNode"
  }
  
  aws_attributes {
    zone_id                = data.aws_availability_zones.available.names[0]
    instance_profile_arn   = aws_iam_instance_profile.databricks.arn
    first_on_demand        = 1
    availability           = "ON_DEMAND"
  }
  
  library {
    pypi {
      package = "great-expectations"
    }
  }
  
  library {
    pypi {
      package = "mlflow"
    }
  }
}

# ============================================================================
# SECRETS MANAGER (Most Popular Secrets Management)
# ============================================================================

resource "aws_secretsmanager_secret" "database_credentials" {
  name = "financial-pipeline/database-credentials"
  
  description = "Database credentials for financial pipeline"
}

resource "aws_secretsmanager_secret" "api_keys" {
  name = "financial-pipeline/api-keys"
  
  description = "External API keys for credit bureaus and data providers"
}

# ============================================================================
# CLOUDWATCH MONITORING (Most Popular AWS Monitoring)
# ============================================================================

resource "aws_cloudwatch_log_group" "pipeline_logs" {
  name              = "/aws/financial-pipeline"
  retention_in_days = 30
}

resource "aws_cloudwatch_dashboard" "pipeline_dashboard" {
  dashboard_name = "financial-data-pipeline"
  
  dashboard_body = jsonencode({
    widgets = [
      {
        type   = "metric"
        x      = 0
        y      = 0
        width  = 12
        height = 6
        
        properties = {
          metrics = [
            ["AWS/MWAA", "TaskSuccessCount", "Environment", aws_mwaa_environment.airflow.name],
            [".", "TaskFailureCount", ".", "."]
          ]
          view    = "timeSeries"
          stacked = false
          region  = var.aws_region
          title   = "Airflow Task Success/Failure"
          period  = 300
        }
      }
    ]
  })
}

# ============================================================================
# DATA SOURCES
# ============================================================================

data "aws_caller_identity" "current" {}

data "aws_availability_zones" "available" {
  state = "available"
}

# ============================================================================
# OUTPUTS
# ============================================================================

output "s3_data_lake_bucket" {
  description = "S3 bucket for data lake"
  value       = aws_s3_bucket.data_lake.id
}

output "airflow_webserver_url" {
  description = "Airflow webserver URL"
  value       = aws_mwaa_environment.airflow.webserver_url
}

output "databricks_workspace_url" {
  description = "Databricks workspace URL"
  value       = databricks_workspace.main.workspace_url
}

output "kms_key_id" {
  description = "KMS key for data encryption"
  value       = aws_kms_key.data_encryption.key_id
}
