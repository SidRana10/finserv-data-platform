{{ config(
    materialized='table',
    tags=['marts', 'risk', 'customer'],
    indexes=[
      {'columns': ['customer_id'], 'unique': true},
      {'columns': ['risk_score']},
      {'columns': ['risk_category']}
    ]
) }}

-- Customer Risk Assessment Mart
-- Combines data from multiple sources to create comprehensive risk profiles

WITH customer_demographics AS (
    SELECT 
        account_id,
        account_name,
        industry_standardized,
        revenue_segment,
        annual_revenue,
        number_of_employees
    FROM {{ ref('stg_salesforce_accounts') }}
),

transaction_summary AS (
    SELECT
        customer_id,
        COUNT(*) AS total_transactions_90d,
        SUM(CASE WHEN transaction_category = 'DEBIT' THEN ABS(transaction_amount) ELSE 0 END) AS total_debits_90d,
        SUM(CASE WHEN transaction_category = 'CREDIT' THEN transaction_amount ELSE 0 END) AS total_credits_90d,
        AVG(ABS(transaction_amount)) AS avg_transaction_amount_90d,
        MAX(ABS(transaction_amount)) AS max_transaction_amount_90d,
        SUM(high_amount_flag) AS high_amount_transactions_90d,
        SUM(round_amount_flag) AS round_amount_transactions_90d,
        SUM(weekend_transaction_flag) AS weekend_transactions_90d,
        SUM(late_night_flag) AS late_night_transactions_90d,
        COUNT(DISTINCT DATE(transaction_date)) AS active_days_90d,
        MAX(transaction_date) AS last_transaction_date
    FROM {{ ref('stg_oracle_transactions') }}
    WHERE transaction_date >= CURRENT_DATE - INTERVAL '90 days'
    GROUP BY customer_id
),

credit_bureau_data AS (
    SELECT 
        customer_id,
        credit_score,
        credit_utilization_ratio,
        total_open_accounts,
        total_debt_amount,
        payment_history_score,
        length_of_credit_history_months,
        recent_inquiries_count,
        derogatory_marks_count
    FROM {{ source('credit_bureau', 'customer_scores') }}
    WHERE report_date = CURRENT_DATE
),

risk_calculation AS (
    SELECT
        COALESCE(ts.customer_id, cbd.customer_id) AS customer_id,
        cd.account_name,
        cd.industry_standardized,
        cd.revenue_segment,
        cd.annual_revenue,
        
        -- Transaction behavior metrics
        COALESCE(ts.total_transactions_90d, 0) AS total_transactions_90d,
        COALESCE(ts.total_debits_90d, 0) AS total_debits_90d,
        COALESCE(ts.total_credits_90d, 0) AS total_credits_90d,
        COALESCE(ts.avg_transaction_amount_90d, 0) AS avg_transaction_amount_90d,
        COALESCE(ts.max_transaction_amount_90d, 0) AS max_transaction_amount_90d,
        COALESCE(ts.high_amount_transactions_90d, 0) AS high_amount_transactions_90d,
        COALESCE(ts.weekend_transactions_90d, 0) AS weekend_transactions_90d,
        COALESCE(ts.late_night_transactions_90d, 0) AS late_night_transactions_90d,
        COALESCE(ts.active_days_90d, 0) AS active_days_90d,
        ts.last_transaction_date,
        
        -- Credit bureau metrics
        COALESCE(cbd.credit_score, 0) AS credit_score,
        COALESCE(cbd.credit_utilization_ratio, 0) AS credit_utilization_ratio,
        COALESCE(cbd.total_open_accounts, 0) AS total_open_accounts,
        COALESCE(cbd.total_debt_amount, 0) AS total_debt_amount,
        COALESCE(cbd.payment_history_score, 0) AS payment_history_score,
        COALESCE(cbd.length_of_credit_history_months, 0) AS length_of_credit_history_months,
        COALESCE(cbd.recent_inquiries_count, 0) AS recent_inquiries_count,
        COALESCE(cbd.derogatory_marks_count, 0) AS derogatory_marks_count,
        
        -- Risk score calculation (simplified version of ML model)
        CASE 
            WHEN cbd.credit_score IS NULL THEN 0.5  -- Missing credit data increases risk
            ELSE 
                LEAST(1.0, GREATEST(0.0,
                    -- Credit score component (40% weight)
                    (850 - COALESCE(cbd.credit_score, 500)) / 850 * 0.4 +
                    
                    -- Credit utilization component (20% weight)  
                    COALESCE(cbd.credit_utilization_ratio, 0.5) * 0.2 +
                    
                    -- Derogatory marks component (20% weight)
                    LEAST(1.0, COALESCE(cbd.derogatory_marks_count, 0) / 5.0) * 0.2 +
                    
                    -- Transaction behavior component (20% weight)
                    (COALESCE(ts.high_amount_transactions_90d, 0) / GREATEST(COALESCE(ts.total_transactions_90d, 1), 1) + 
                     COALESCE(ts.late_night_transactions_90d, 0) / GREATEST(COALESCE(ts.total_transactions_90d, 1), 1)) * 0.2
                ))
        END AS risk_score,
        
        -- Fraud indicators
        CASE WHEN COALESCE(ts.high_amount_transactions_90d, 0) > 5 THEN 1 ELSE 0 END AS frequent_high_amount_flag,
        CASE WHEN COALESCE(ts.late_night_transactions_90d, 0) > 10 THEN 1 ELSE 0 END AS frequent_late_night_flag,
        CASE WHEN COALESCE(cbd.recent_inquiries_count, 0) > 6 THEN 1 ELSE 0 END AS multiple_inquiries_flag,
        CASE WHEN ts.last_transaction_date < CURRENT_DATE - INTERVAL '30 days' THEN 1 ELSE 0 END AS inactive_account_flag
        
    FROM transaction_summary ts
    FULL OUTER JOIN credit_bureau_data cbd ON ts.customer_id = cbd.customer_id
    LEFT JOIN customer_demographics cd ON ts.customer_id = cd.account_id
),

final AS (
    SELECT 
        *,
        
        -- Risk categorization
        CASE 
            WHEN risk_score >= {{ var('risk_model.high_risk_threshold') }} THEN 'High'
            WHEN risk_score >= {{ var('risk_model.medium_risk_threshold') }} THEN 'Medium'
            ELSE 'Low'
        END AS risk_category,
        
        -- Overall fraud score
        frequent_high_amount_flag + frequent_late_night_flag + multiple_inquiries_flag + inactive_account_flag AS fraud_indicator_count,
        
        -- Regulatory flags
        CASE WHEN total_transactions_90d > 10000 OR max_transaction_amount_90d > 10000 THEN 1 ELSE 0 END AS ctr_reporting_flag,
        CASE WHEN frequent_high_amount_flag = 1 OR frequent_late_night_flag = 1 THEN 1 ELSE 0 END AS sar_review_flag,
        
        -- Audit fields
        CURRENT_TIMESTAMP() AS assessment_timestamp,
        '{{ var("risk_model.version") }}' AS model_version,
        '{{ var("execution_date") }}' AS execution_date
        
    FROM risk_calculation
)

SELECT * FROM final
