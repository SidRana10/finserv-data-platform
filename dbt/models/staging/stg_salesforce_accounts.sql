{{ config(
    materialized='view',
    tags=['staging', 'salesforce']
) }}

-- Staging model for Salesforce account data
-- Cleans and standardizes raw Salesforce data

WITH source AS (
    SELECT * FROM {{ source('salesforce', 'accounts') }}
),

cleaned AS (
    SELECT
        id AS account_id,
        name AS account_name,
        type AS account_type,
        industry,
        annual_revenue,
        number_of_employees,
        billing_street,
        billing_city,
        billing_state,
        billing_postal_code,
        billing_country,
        phone,
        website,
        owner_id,
        created_date,
        last_modified_date,
        is_deleted,
        
        -- Standardize revenue buckets
        CASE 
            WHEN annual_revenue < 1000000 THEN 'Small'
            WHEN annual_revenue < 10000000 THEN 'Medium' 
            WHEN annual_revenue < 100000000 THEN 'Large'
            ELSE 'Enterprise'
        END AS revenue_segment,
        
        -- Clean and standardize industry
        CASE
            WHEN LOWER(industry) LIKE '%bank%' OR LOWER(industry) LIKE '%financial%' THEN 'Financial Services'
            WHEN LOWER(industry) LIKE '%tech%' OR LOWER(industry) LIKE '%software%' THEN 'Technology'
            WHEN LOWER(industry) LIKE '%health%' OR LOWER(industry) LIKE '%medical%' THEN 'Healthcare'
            WHEN LOWER(industry) LIKE '%retail%' OR LOWER(industry) LIKE '%consumer%' THEN 'Retail'
            ELSE COALESCE(industry, 'Other')
        END AS industry_standardized,
        
        -- Data quality flags
        CASE WHEN phone IS NULL OR LENGTH(phone) < 10 THEN 1 ELSE 0 END AS missing_phone_flag,
        CASE WHEN website IS NULL OR website = '' THEN 1 ELSE 0 END AS missing_website_flag,
        CASE WHEN annual_revenue IS NULL THEN 1 ELSE 0 END AS missing_revenue_flag,
        
        -- Audit fields
        CURRENT_TIMESTAMP() AS dbt_loaded_at,
        '{{ var("execution_date") }}' AS execution_date
        
    FROM source
    WHERE is_deleted = FALSE
)

SELECT * FROM cleaned
