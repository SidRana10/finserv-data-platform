{{ config(
    materialized='view',
    tags=['staging', 'oracle', 'transactions']
) }}

-- Staging model for Oracle banking transactions
-- Processes CDC data from core banking system

WITH source AS (
    SELECT * FROM {{ source('oracle_cdc', 'transactions') }}
),

cleaned AS (
    SELECT
        transaction_id,
        account_id,
        customer_id,
        transaction_type,
        transaction_amount,
        transaction_date,
        transaction_time,
        posting_date,
        description,
        merchant_name,
        merchant_category_code,
        card_number_masked,
        channel,
        location_city,
        location_state,
        location_country,
        auth_code,
        reference_number,
        balance_after_transaction,
        created_timestamp,
        updated_timestamp,
        
        -- Standardize transaction types
        CASE 
            WHEN UPPER(transaction_type) IN ('DEBIT', 'WITHDRAWAL', 'PURCHASE') THEN 'DEBIT'
            WHEN UPPER(transaction_type) IN ('CREDIT', 'DEPOSIT', 'REFUND') THEN 'CREDIT'
            WHEN UPPER(transaction_type) IN ('TRANSFER', 'TRANSFER_IN', 'TRANSFER_OUT') THEN 'TRANSFER'
            WHEN UPPER(transaction_type) IN ('FEE', 'CHARGE', 'PENALTY') THEN 'FEE'
            ELSE 'OTHER'
        END AS transaction_category,
        
        -- Calculate transaction hour for analysis
        EXTRACT(HOUR FROM transaction_time) AS transaction_hour,
        
        -- Flag unusual transaction amounts (potential fraud indicators)
        CASE 
            WHEN ABS(transaction_amount) > 10000 THEN 1 
            ELSE 0 
        END AS high_amount_flag,
        
        -- Flag round dollar amounts (potential fraud indicator)
        CASE 
            WHEN transaction_amount % 100 = 0 AND ABS(transaction_amount) > 500 THEN 1 
            ELSE 0 
        END AS round_amount_flag,
        
        -- Flag weekend transactions
        CASE 
            WHEN DAYOFWEEK(transaction_date) IN (1, 7) THEN 1 
            ELSE 0 
        END AS weekend_transaction_flag,
        
        -- Flag late night transactions (potential fraud indicator)
        CASE 
            WHEN EXTRACT(HOUR FROM transaction_time) BETWEEN 1 AND 5 THEN 1 
            ELSE 0 
        END AS late_night_flag,
        
        -- Data quality checks
        CASE WHEN transaction_amount = 0 THEN 1 ELSE 0 END AS zero_amount_flag,
        CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END AS missing_customer_flag,
        CASE WHEN account_id IS NULL THEN 1 ELSE 0 END AS missing_account_flag,
        
        -- Audit fields
        CURRENT_TIMESTAMP() AS dbt_loaded_at,
        '{{ var("execution_date") }}' AS execution_date
        
    FROM source
    WHERE transaction_date >= '2024-01-01'  -- Only process recent transactions
      AND transaction_amount IS NOT NULL
      AND transaction_id IS NOT NULL
)

SELECT * FROM cleaned
