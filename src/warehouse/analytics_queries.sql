-- ============================================================================
-- FinStreamX Analytics Queries
-- Business Intelligence Queries for Fintech Transaction Analysis
-- ============================================================================
-- 
-- These queries are designed for common fintech analytics use cases:
-- 1. Revenue & Volume Analysis
-- 2. Fraud Detection & Risk
-- 3. Customer Behavior
-- 4. Merchant Performance
-- 5. Geographic Insights
-- 6. Time-based Patterns
-- 7. Executive Dashboards
-- ============================================================================


-- ============================================================================
-- 1. REVENUE & VOLUME ANALYSIS
-- ============================================================================

-- -----------------------------------------------------------------------------
-- Q1: Daily Transaction Volume and Revenue
-- -----------------------------------------------------------------------------
SELECT 
    dt.date_value AS transaction_date,
    dt.day_name,
    COUNT(*) AS transaction_count,
    COUNT(DISTINCT ft.user_key) AS unique_users,
    SUM(ft.amount_usd) AS total_volume_usd,
    AVG(ft.amount_usd) AS avg_transaction_usd,
    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY ft.amount_usd) AS median_transaction_usd
FROM fact_transactions ft
JOIN dim_time dt ON ft.time_key = dt.time_key
WHERE dt.date_value >= CURRENT_DATE - INTERVAL '30 days'
GROUP BY dt.date_value, dt.day_name
ORDER BY dt.date_value DESC;


-- -----------------------------------------------------------------------------
-- Q2: Monthly Revenue Trend with MoM Growth
-- -----------------------------------------------------------------------------
WITH monthly_revenue AS (
    SELECT 
        dt.year_month,
        SUM(ft.amount_usd) AS revenue_usd,
        COUNT(*) AS transaction_count
    FROM fact_transactions ft
    JOIN dim_time dt ON ft.time_key = dt.time_key
    WHERE dt.date_value >= DATE_TRUNC('month', CURRENT_DATE) - INTERVAL '12 months'
    GROUP BY dt.year_month
)
SELECT 
    year_month,
    revenue_usd,
    transaction_count,
    LAG(revenue_usd) OVER (ORDER BY year_month) AS prev_month_revenue,
    ROUND(
        (revenue_usd - LAG(revenue_usd) OVER (ORDER BY year_month)) / 
        NULLIF(LAG(revenue_usd) OVER (ORDER BY year_month), 0) * 100, 
        2
    ) AS revenue_growth_pct
FROM monthly_revenue
ORDER BY year_month;


-- -----------------------------------------------------------------------------
-- Q3: Revenue by Merchant Category
-- -----------------------------------------------------------------------------
SELECT 
    dm.merchant_category,
    COUNT(*) AS transaction_count,
    SUM(ft.amount_usd) AS total_revenue_usd,
    AVG(ft.amount_usd) AS avg_transaction_usd,
    COUNT(DISTINCT ft.user_key) AS unique_customers,
    ROUND(SUM(ft.amount_usd) * 100.0 / SUM(SUM(ft.amount_usd)) OVER (), 2) AS revenue_share_pct
FROM fact_transactions ft
JOIN dim_merchants dm ON ft.merchant_key = dm.merchant_key
JOIN dim_time dt ON ft.time_key = dt.time_key
WHERE dt.date_value >= CURRENT_DATE - INTERVAL '30 days'
GROUP BY dm.merchant_category
ORDER BY total_revenue_usd DESC;


-- -----------------------------------------------------------------------------
-- Q4: Payment Method Distribution
-- -----------------------------------------------------------------------------
SELECT 
    dp.payment_method_name,
    dp.payment_type,
    COUNT(*) AS transaction_count,
    SUM(ft.amount_usd) AS total_volume_usd,
    AVG(ft.amount_usd) AS avg_amount_usd,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS volume_share_pct
FROM fact_transactions ft
JOIN dim_payment_method dp ON ft.payment_method_key = dp.payment_method_key
GROUP BY dp.payment_method_name, dp.payment_type
ORDER BY transaction_count DESC;


-- ============================================================================
-- 2. FRAUD DETECTION & RISK ANALYSIS
-- ============================================================================

-- -----------------------------------------------------------------------------
-- Q5: Fraud Rate by Day
-- -----------------------------------------------------------------------------
SELECT 
    dt.date_value,
    COUNT(*) AS total_transactions,
    SUM(CASE WHEN ft.is_flagged THEN 1 ELSE 0 END) AS flagged_transactions,
    SUM(CASE WHEN ft.is_flagged THEN ft.amount_usd ELSE 0 END) AS flagged_volume_usd,
    ROUND(
        SUM(CASE WHEN ft.is_flagged THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 
        4
    ) AS fraud_rate_pct,
    AVG(ft.risk_score) AS avg_risk_score
FROM fact_transactions ft
JOIN dim_time dt ON ft.time_key = dt.time_key
WHERE dt.date_value >= CURRENT_DATE - INTERVAL '30 days'
GROUP BY dt.date_value
ORDER BY dt.date_value;


-- -----------------------------------------------------------------------------
-- Q6: High-Risk Transactions (Requires Review)
-- -----------------------------------------------------------------------------
SELECT 
    ft.transaction_id,
    du.user_id,
    dm.merchant_name,
    dm.merchant_category,
    ft.amount_usd,
    ft.risk_score,
    ft.fraud_indicators,
    ft.event_timestamp,
    dl.country_name,
    dl.city
FROM fact_transactions ft
JOIN dim_users du ON ft.user_key = du.user_key
JOIN dim_merchants dm ON ft.merchant_key = dm.merchant_key
LEFT JOIN dim_location dl ON ft.location_key = dl.location_key
WHERE ft.is_flagged = TRUE
    AND ft.risk_score >= 70
ORDER BY ft.risk_score DESC, ft.amount_usd DESC
LIMIT 100;


-- -----------------------------------------------------------------------------
-- Q7: Fraud Analysis by Merchant Category
-- -----------------------------------------------------------------------------
SELECT 
    dm.merchant_category,
    COUNT(*) AS total_transactions,
    SUM(CASE WHEN ft.is_flagged THEN 1 ELSE 0 END) AS flagged_count,
    SUM(CASE WHEN ft.is_flagged THEN ft.amount_usd ELSE 0 END) AS flagged_volume_usd,
    ROUND(
        SUM(CASE WHEN ft.is_flagged THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 
        4
    ) AS fraud_rate_pct,
    AVG(ft.risk_score) AS avg_risk_score
FROM fact_transactions ft
JOIN dim_merchants dm ON ft.merchant_key = dm.merchant_key
GROUP BY dm.merchant_category
HAVING COUNT(*) >= 100  -- Minimum sample size
ORDER BY fraud_rate_pct DESC;


-- -----------------------------------------------------------------------------
-- Q8: Fraud Patterns by Time of Day
-- -----------------------------------------------------------------------------
SELECT 
    EXTRACT(HOUR FROM ft.event_timestamp) AS hour_of_day,
    COUNT(*) AS total_transactions,
    SUM(CASE WHEN ft.is_flagged THEN 1 ELSE 0 END) AS flagged_count,
    ROUND(
        SUM(CASE WHEN ft.is_flagged THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 
        4
    ) AS fraud_rate_pct,
    AVG(ft.risk_score) AS avg_risk_score
FROM fact_transactions ft
GROUP BY EXTRACT(HOUR FROM ft.event_timestamp)
ORDER BY hour_of_day;


-- ============================================================================
-- 3. CUSTOMER BEHAVIOR ANALYSIS
-- ============================================================================

-- -----------------------------------------------------------------------------
-- Q9: Customer Segmentation by Spend
-- -----------------------------------------------------------------------------
WITH user_spend AS (
    SELECT 
        du.user_id,
        du.user_segment,
        COUNT(*) AS transaction_count,
        SUM(ft.amount_usd) AS total_spend_usd,
        AVG(ft.amount_usd) AS avg_transaction_usd,
        MIN(ft.event_timestamp) AS first_transaction,
        MAX(ft.event_timestamp) AS last_transaction
    FROM fact_transactions ft
    JOIN dim_users du ON ft.user_key = du.user_key
    GROUP BY du.user_id, du.user_segment
)
SELECT 
    CASE 
        WHEN total_spend_usd >= 10000 THEN 'VIP (10K+)'
        WHEN total_spend_usd >= 5000 THEN 'High (5K-10K)'
        WHEN total_spend_usd >= 1000 THEN 'Medium (1K-5K)'
        WHEN total_spend_usd >= 100 THEN 'Low (100-1K)'
        ELSE 'Minimal (<100)'
    END AS spend_tier,
    COUNT(*) AS user_count,
    ROUND(AVG(transaction_count), 2) AS avg_transactions,
    ROUND(AVG(total_spend_usd), 2) AS avg_spend_usd,
    SUM(total_spend_usd) AS total_tier_revenue_usd
FROM user_spend
GROUP BY 
    CASE 
        WHEN total_spend_usd >= 10000 THEN 'VIP (10K+)'
        WHEN total_spend_usd >= 5000 THEN 'High (5K-10K)'
        WHEN total_spend_usd >= 1000 THEN 'Medium (1K-5K)'
        WHEN total_spend_usd >= 100 THEN 'Low (100-1K)'
        ELSE 'Minimal (<100)'
    END
ORDER BY MIN(total_spend_usd) DESC;


-- -----------------------------------------------------------------------------
-- Q10: Customer Retention - Cohort Analysis
-- -----------------------------------------------------------------------------
WITH user_cohorts AS (
    SELECT 
        du.user_key,
        DATE_TRUNC('month', MIN(ft.event_timestamp)) AS cohort_month
    FROM fact_transactions ft
    JOIN dim_users du ON ft.user_key = du.user_key
    GROUP BY du.user_key
),
monthly_activity AS (
    SELECT 
        uc.cohort_month,
        DATE_TRUNC('month', ft.event_timestamp) AS activity_month,
        COUNT(DISTINCT ft.user_key) AS active_users
    FROM fact_transactions ft
    JOIN user_cohorts uc ON ft.user_key = uc.user_key
    GROUP BY uc.cohort_month, DATE_TRUNC('month', ft.event_timestamp)
)
SELECT 
    cohort_month,
    activity_month,
    EXTRACT(MONTH FROM activity_month) - EXTRACT(MONTH FROM cohort_month) +
    (EXTRACT(YEAR FROM activity_month) - EXTRACT(YEAR FROM cohort_month)) * 12 AS months_since_first,
    active_users
FROM monthly_activity
WHERE cohort_month >= DATE_TRUNC('month', CURRENT_DATE) - INTERVAL '6 months'
ORDER BY cohort_month, activity_month;


-- -----------------------------------------------------------------------------
-- Q11: RFM Analysis (Recency, Frequency, Monetary)
-- -----------------------------------------------------------------------------
WITH user_rfm AS (
    SELECT 
        du.user_id,
        du.user_segment,
        MAX(ft.event_timestamp) AS last_transaction,
        CURRENT_DATE - MAX(ft.event_timestamp)::DATE AS recency_days,
        COUNT(*) AS frequency,
        SUM(ft.amount_usd) AS monetary
    FROM fact_transactions ft
    JOIN dim_users du ON ft.user_key = du.user_key
    GROUP BY du.user_id, du.user_segment
),
rfm_scores AS (
    SELECT 
        *,
        NTILE(5) OVER (ORDER BY recency_days DESC) AS r_score,
        NTILE(5) OVER (ORDER BY frequency) AS f_score,
        NTILE(5) OVER (ORDER BY monetary) AS m_score
    FROM user_rfm
)
SELECT 
    user_id,
    user_segment,
    recency_days,
    frequency,
    ROUND(monetary, 2) AS monetary,
    r_score,
    f_score,
    m_score,
    CONCAT(r_score, f_score, m_score) AS rfm_segment
FROM rfm_scores
ORDER BY (r_score + f_score + m_score) DESC
LIMIT 100;


-- ============================================================================
-- 4. MERCHANT PERFORMANCE
-- ============================================================================

-- -----------------------------------------------------------------------------
-- Q12: Top Merchants by Revenue
-- -----------------------------------------------------------------------------
SELECT 
    dm.merchant_id,
    dm.merchant_name,
    dm.merchant_category,
    COUNT(*) AS transaction_count,
    COUNT(DISTINCT ft.user_key) AS unique_customers,
    SUM(ft.amount_usd) AS total_revenue_usd,
    AVG(ft.amount_usd) AS avg_transaction_usd,
    SUM(ft.amount_usd) / COUNT(DISTINCT ft.user_key) AS revenue_per_customer
FROM fact_transactions ft
JOIN dim_merchants dm ON ft.merchant_key = dm.merchant_key
JOIN dim_time dt ON ft.time_key = dt.time_key
WHERE dt.date_value >= CURRENT_DATE - INTERVAL '30 days'
GROUP BY dm.merchant_id, dm.merchant_name, dm.merchant_category
ORDER BY total_revenue_usd DESC
LIMIT 20;


-- -----------------------------------------------------------------------------
-- Q13: Merchant Growth Analysis
-- -----------------------------------------------------------------------------
WITH monthly_merchant AS (
    SELECT 
        dm.merchant_id,
        dm.merchant_name,
        dt.year_month,
        SUM(ft.amount_usd) AS revenue_usd,
        COUNT(*) AS transaction_count
    FROM fact_transactions ft
    JOIN dim_merchants dm ON ft.merchant_key = dm.merchant_key
    JOIN dim_time dt ON ft.time_key = dt.time_key
    WHERE dt.date_value >= DATE_TRUNC('month', CURRENT_DATE) - INTERVAL '3 months'
    GROUP BY dm.merchant_id, dm.merchant_name, dt.year_month
)
SELECT 
    merchant_id,
    merchant_name,
    year_month,
    revenue_usd,
    LAG(revenue_usd) OVER (PARTITION BY merchant_id ORDER BY year_month) AS prev_month_revenue,
    ROUND(
        (revenue_usd - LAG(revenue_usd) OVER (PARTITION BY merchant_id ORDER BY year_month)) / 
        NULLIF(LAG(revenue_usd) OVER (PARTITION BY merchant_id ORDER BY year_month), 0) * 100,
        2
    ) AS growth_pct
FROM monthly_merchant
ORDER BY merchant_id, year_month;


-- ============================================================================
-- 5. GEOGRAPHIC INSIGHTS
-- ============================================================================

-- -----------------------------------------------------------------------------
-- Q14: Transaction Volume by Country
-- -----------------------------------------------------------------------------
SELECT 
    dl.country_name,
    dl.country_code,
    COUNT(*) AS transaction_count,
    COUNT(DISTINCT ft.user_key) AS unique_users,
    SUM(ft.amount_usd) AS total_volume_usd,
    AVG(ft.amount_usd) AS avg_transaction_usd,
    SUM(CASE WHEN ft.is_flagged THEN 1 ELSE 0 END) AS flagged_count,
    ROUND(
        SUM(CASE WHEN ft.is_flagged THEN 1 ELSE 0 END) * 100.0 / NULLIF(COUNT(*), 0), 
        4
    ) AS fraud_rate_pct
FROM fact_transactions ft
JOIN dim_location dl ON ft.location_key = dl.location_key
GROUP BY dl.country_name, dl.country_code
ORDER BY total_volume_usd DESC;


-- -----------------------------------------------------------------------------
-- Q15: City-Level Analytics
-- -----------------------------------------------------------------------------
SELECT 
    dl.country_name,
    dl.city,
    COUNT(*) AS transaction_count,
    SUM(ft.amount_usd) AS total_volume_usd,
    AVG(ft.amount_usd) AS avg_transaction_usd,
    COUNT(DISTINCT ft.user_key) AS unique_users,
    COUNT(DISTINCT ft.merchant_key) AS unique_merchants
FROM fact_transactions ft
JOIN dim_location dl ON ft.location_key = dl.location_key
JOIN dim_time dt ON ft.time_key = dt.time_key
WHERE dt.date_value >= CURRENT_DATE - INTERVAL '30 days'
GROUP BY dl.country_name, dl.city
HAVING COUNT(*) >= 10
ORDER BY total_volume_usd DESC
LIMIT 50;


-- ============================================================================
-- 6. TIME-BASED PATTERNS
-- ============================================================================

-- -----------------------------------------------------------------------------
-- Q16: Day of Week Analysis
-- -----------------------------------------------------------------------------
SELECT 
    dt.day_name,
    dt.day_of_week,
    COUNT(*) AS transaction_count,
    SUM(ft.amount_usd) AS total_volume_usd,
    AVG(ft.amount_usd) AS avg_transaction_usd,
    ROUND(
        SUM(CASE WHEN ft.is_flagged THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 
        4
    ) AS fraud_rate_pct
FROM fact_transactions ft
JOIN dim_time dt ON ft.time_key = dt.time_key
GROUP BY dt.day_name, dt.day_of_week
ORDER BY dt.day_of_week;


-- -----------------------------------------------------------------------------
-- Q17: Hourly Transaction Pattern
-- -----------------------------------------------------------------------------
SELECT 
    EXTRACT(HOUR FROM ft.event_timestamp) AS hour_of_day,
    COUNT(*) AS transaction_count,
    SUM(ft.amount_usd) AS total_volume_usd,
    AVG(ft.amount_usd) AS avg_transaction_usd,
    COUNT(DISTINCT ft.user_key) AS unique_users
FROM fact_transactions ft
GROUP BY EXTRACT(HOUR FROM ft.event_timestamp)
ORDER BY hour_of_day;


-- -----------------------------------------------------------------------------
-- Q18: Weekend vs Weekday Comparison
-- -----------------------------------------------------------------------------
SELECT 
    CASE WHEN dt.is_weekend THEN 'Weekend' ELSE 'Weekday' END AS day_type,
    COUNT(*) AS transaction_count,
    SUM(ft.amount_usd) AS total_volume_usd,
    AVG(ft.amount_usd) AS avg_transaction_usd,
    COUNT(DISTINCT ft.user_key) AS unique_users,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS transaction_share_pct
FROM fact_transactions ft
JOIN dim_time dt ON ft.time_key = dt.time_key
GROUP BY CASE WHEN dt.is_weekend THEN 'Weekend' ELSE 'Weekday' END;


-- ============================================================================
-- 7. EXECUTIVE DASHBOARD QUERIES
-- ============================================================================

-- -----------------------------------------------------------------------------
-- Q19: KPI Summary - Last 24 Hours
-- -----------------------------------------------------------------------------
SELECT 
    COUNT(*) AS transactions_24h,
    SUM(ft.amount_usd) AS volume_24h_usd,
    COUNT(DISTINCT ft.user_key) AS active_users_24h,
    COUNT(DISTINCT ft.merchant_key) AS active_merchants_24h,
    AVG(ft.amount_usd) AS avg_transaction_24h_usd,
    SUM(CASE WHEN ft.is_flagged THEN 1 ELSE 0 END) AS flagged_24h,
    ROUND(
        SUM(CASE WHEN ft.is_flagged THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 
        4
    ) AS fraud_rate_24h_pct,
    AVG(ft.risk_score) AS avg_risk_score_24h
FROM fact_transactions ft
WHERE ft.event_timestamp >= CURRENT_TIMESTAMP - INTERVAL '24 hours';


-- -----------------------------------------------------------------------------
-- Q20: KPI Comparison - This Week vs Last Week
-- -----------------------------------------------------------------------------
WITH this_week AS (
    SELECT 
        'This Week' AS period,
        COUNT(*) AS transaction_count,
        SUM(ft.amount_usd) AS volume_usd,
        COUNT(DISTINCT ft.user_key) AS unique_users
    FROM fact_transactions ft
    JOIN dim_time dt ON ft.time_key = dt.time_key
    WHERE dt.date_value >= DATE_TRUNC('week', CURRENT_DATE)
),
last_week AS (
    SELECT 
        'Last Week' AS period,
        COUNT(*) AS transaction_count,
        SUM(ft.amount_usd) AS volume_usd,
        COUNT(DISTINCT ft.user_key) AS unique_users
    FROM fact_transactions ft
    JOIN dim_time dt ON ft.time_key = dt.time_key
    WHERE dt.date_value >= DATE_TRUNC('week', CURRENT_DATE) - INTERVAL '7 days'
        AND dt.date_value < DATE_TRUNC('week', CURRENT_DATE)
)
SELECT * FROM this_week
UNION ALL
SELECT * FROM last_week;


-- -----------------------------------------------------------------------------
-- Q21: Real-Time Anomaly Detection - Unusual Activity
-- -----------------------------------------------------------------------------
WITH hourly_baseline AS (
    SELECT 
        EXTRACT(HOUR FROM ft.event_timestamp) AS hour_of_day,
        AVG(COUNT(*)) OVER (PARTITION BY EXTRACT(HOUR FROM ft.event_timestamp)) AS avg_hourly_count,
        STDDEV(COUNT(*)) OVER (PARTITION BY EXTRACT(HOUR FROM ft.event_timestamp)) AS stddev_hourly_count
    FROM fact_transactions ft
    JOIN dim_time dt ON ft.time_key = dt.time_key
    WHERE dt.date_value >= CURRENT_DATE - INTERVAL '30 days'
    GROUP BY EXTRACT(HOUR FROM ft.event_timestamp), dt.date_value
),
current_hour AS (
    SELECT 
        EXTRACT(HOUR FROM CURRENT_TIMESTAMP) AS hour_of_day,
        COUNT(*) AS current_count
    FROM fact_transactions ft
    WHERE ft.event_timestamp >= DATE_TRUNC('hour', CURRENT_TIMESTAMP)
)
SELECT 
    ch.hour_of_day,
    ch.current_count,
    ROUND(AVG(hb.avg_hourly_count), 2) AS baseline_avg,
    ROUND(AVG(hb.stddev_hourly_count), 2) AS baseline_stddev,
    CASE 
        WHEN ch.current_count > AVG(hb.avg_hourly_count) + 2 * AVG(hb.stddev_hourly_count) 
        THEN 'UNUSUALLY HIGH'
        WHEN ch.current_count < AVG(hb.avg_hourly_count) - 2 * AVG(hb.stddev_hourly_count) 
        THEN 'UNUSUALLY LOW'
        ELSE 'NORMAL'
    END AS anomaly_status
FROM current_hour ch
LEFT JOIN hourly_baseline hb ON ch.hour_of_day = hb.hour_of_day
GROUP BY ch.hour_of_day, ch.current_count;
