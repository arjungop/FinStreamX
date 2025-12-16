-- ============================================================================
-- FinStreamX Data Warehouse DDL
-- Star Schema Design for Transaction Analytics
-- ============================================================================
-- 
-- This DDL creates a star schema optimized for fintech transaction analytics:
-- - fact_transactions: Central fact table with transaction measures
-- - dim_users: User dimension with profile attributes
-- - dim_merchants: Merchant dimension with category and location
-- - dim_time: Time dimension for temporal analytics
-- - dim_payment_method: Payment method dimension
-- - dim_location: Geographic dimension
--
-- Designed for DuckDB but compatible with PostgreSQL with minor modifications
-- ============================================================================

-- ============================================================================
-- DIMENSION TABLES
-- ============================================================================

-- -----------------------------------------------------------------------------
-- dim_time: Time dimension for date-based analysis
-- Granularity: Day
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_time (
    time_key INTEGER PRIMARY KEY,          -- YYYYMMDD format
    date_value DATE NOT NULL,
    year INTEGER NOT NULL,
    quarter INTEGER NOT NULL,
    month INTEGER NOT NULL,
    month_name VARCHAR(20) NOT NULL,
    week_of_year INTEGER NOT NULL,
    day_of_month INTEGER NOT NULL,
    day_of_week INTEGER NOT NULL,          -- 1=Monday, 7=Sunday
    day_name VARCHAR(20) NOT NULL,
    is_weekend BOOLEAN NOT NULL,
    is_month_end BOOLEAN NOT NULL,
    is_quarter_end BOOLEAN NOT NULL,
    fiscal_year INTEGER,
    fiscal_quarter INTEGER,
    
    -- Useful for filtering and reporting
    year_month VARCHAR(7) NOT NULL,        -- YYYY-MM format
    year_quarter VARCHAR(7) NOT NULL       -- YYYY-Q# format
);

-- -----------------------------------------------------------------------------
-- dim_users: User/Customer dimension
-- SCD Type 1 (overwrite) for simplicity
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_users (
    user_key INTEGER PRIMARY KEY,
    user_id VARCHAR(50) NOT NULL UNIQUE,
    
    -- User profile
    user_segment VARCHAR(50),              -- premium, standard, basic
    registration_date DATE,
    account_status VARCHAR(20),            -- active, suspended, closed
    
    -- Risk profile
    risk_tier VARCHAR(20),                 -- low, medium, high
    kyc_verified BOOLEAN DEFAULT FALSE,
    
    -- Aggregated metrics (updated periodically)
    lifetime_transaction_count INTEGER DEFAULT 0,
    lifetime_spend_usd DECIMAL(18, 2) DEFAULT 0,
    avg_transaction_amount DECIMAL(18, 2) DEFAULT 0,
    preferred_category VARCHAR(50),
    preferred_payment_method VARCHAR(50),
    
    -- Metadata
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    
    -- For SCD Type 2 if needed later
    effective_from DATE,
    effective_to DATE,
    is_current BOOLEAN DEFAULT TRUE
);

-- Index for efficient lookups
CREATE INDEX IF NOT EXISTS idx_dim_users_user_id ON dim_users(user_id);
CREATE INDEX IF NOT EXISTS idx_dim_users_segment ON dim_users(user_segment);

-- -----------------------------------------------------------------------------
-- dim_merchants: Merchant dimension
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_merchants (
    merchant_key INTEGER PRIMARY KEY,
    merchant_id VARCHAR(50) NOT NULL UNIQUE,
    merchant_name VARCHAR(255),
    
    -- Category hierarchy
    merchant_category VARCHAR(50) NOT NULL,
    merchant_subcategory VARCHAR(50),
    mcc_code VARCHAR(10),                  -- Merchant Category Code
    
    -- Business details
    business_type VARCHAR(50),             -- online, physical, hybrid
    industry VARCHAR(100),
    
    -- Risk profile
    risk_tier VARCHAR(20),                 -- low, medium, high
    is_verified BOOLEAN DEFAULT FALSE,
    
    -- Aggregated metrics
    lifetime_transaction_count INTEGER DEFAULT 0,
    lifetime_revenue_usd DECIMAL(18, 2) DEFAULT 0,
    avg_transaction_amount DECIMAL(18, 2) DEFAULT 0,
    unique_customers INTEGER DEFAULT 0,
    
    -- Metadata
    onboarding_date DATE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_dim_merchants_merchant_id ON dim_merchants(merchant_id);
CREATE INDEX IF NOT EXISTS idx_dim_merchants_category ON dim_merchants(merchant_category);

-- -----------------------------------------------------------------------------
-- dim_payment_method: Payment method dimension
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_payment_method (
    payment_method_key INTEGER PRIMARY KEY,
    payment_method_code VARCHAR(50) NOT NULL UNIQUE,
    payment_method_name VARCHAR(100) NOT NULL,
    payment_type VARCHAR(50),              -- card, transfer, wallet, crypto
    payment_network VARCHAR(50),           -- visa, mastercard, etc.
    is_instant BOOLEAN DEFAULT FALSE,
    processing_fee_pct DECIMAL(5, 4),
    
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- -----------------------------------------------------------------------------
-- dim_location: Geographic dimension
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_location (
    location_key INTEGER PRIMARY KEY,
    country_code VARCHAR(2) NOT NULL,
    country_name VARCHAR(100),
    region_code VARCHAR(20),
    region_name VARCHAR(100),
    city VARCHAR(100),
    timezone VARCHAR(50),
    
    -- Geographic hierarchy for drill-down
    continent VARCHAR(50),
    sub_region VARCHAR(100),
    
    -- Regulatory
    currency_code VARCHAR(3),
    is_high_risk_country BOOLEAN DEFAULT FALSE,
    
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    
    UNIQUE(country_code, region_code, city)
);

CREATE INDEX IF NOT EXISTS idx_dim_location_country ON dim_location(country_code);

-- -----------------------------------------------------------------------------
-- dim_transaction_status: Status dimension
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_transaction_status (
    status_key INTEGER PRIMARY KEY,
    status_code VARCHAR(50) NOT NULL UNIQUE,
    status_name VARCHAR(100) NOT NULL,
    status_category VARCHAR(50),           -- success, failure, pending
    is_terminal BOOLEAN NOT NULL,          -- true if final state
    
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Populate status dimension
INSERT INTO dim_transaction_status (status_key, status_code, status_name, status_category, is_terminal)
VALUES 
    (1, 'pending', 'Pending', 'pending', FALSE),
    (2, 'completed', 'Completed', 'success', TRUE),
    (3, 'failed', 'Failed', 'failure', TRUE),
    (4, 'cancelled', 'Cancelled', 'failure', TRUE),
    (5, 'flagged', 'Flagged for Review', 'pending', FALSE)
ON CONFLICT (status_code) DO NOTHING;


-- ============================================================================
-- FACT TABLES
-- ============================================================================

-- -----------------------------------------------------------------------------
-- fact_transactions: Core transaction fact table
-- Grain: One row per transaction
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS fact_transactions (
    -- Surrogate key
    transaction_key BIGINT PRIMARY KEY,
    
    -- Natural key
    transaction_id VARCHAR(50) NOT NULL UNIQUE,
    
    -- Foreign keys to dimensions
    user_key INTEGER REFERENCES dim_users(user_key),
    merchant_key INTEGER REFERENCES dim_merchants(merchant_key),
    time_key INTEGER REFERENCES dim_time(time_key),
    payment_method_key INTEGER REFERENCES dim_payment_method(payment_method_key),
    location_key INTEGER REFERENCES dim_location(location_key),
    status_key INTEGER REFERENCES dim_transaction_status(status_key),
    
    -- Transaction type
    transaction_type VARCHAR(50) NOT NULL,  -- purchase, refund, transfer, etc.
    
    -- Measures - original
    amount DECIMAL(18, 2) NOT NULL,
    currency VARCHAR(3) NOT NULL,
    
    -- Measures - normalized
    amount_usd DECIMAL(18, 2) NOT NULL,
    exchange_rate DECIMAL(18, 8),
    
    -- Fees (if applicable)
    processing_fee_usd DECIMAL(18, 2) DEFAULT 0,
    net_amount_usd DECIMAL(18, 2),
    
    -- Risk measures
    risk_score DECIMAL(5, 2),
    is_flagged BOOLEAN DEFAULT FALSE,
    fraud_indicators TEXT,                  -- JSON array of triggered rules
    
    -- Timestamps
    event_timestamp TIMESTAMP NOT NULL,
    processed_timestamp TIMESTAMP,
    
    -- Data quality
    data_quality_score DECIMAL(5, 2),
    
    -- Lineage
    source_system VARCHAR(50),
    batch_id VARCHAR(50),
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Indexes for common query patterns
CREATE INDEX IF NOT EXISTS idx_fact_tx_time ON fact_transactions(time_key);
CREATE INDEX IF NOT EXISTS idx_fact_tx_user ON fact_transactions(user_key);
CREATE INDEX IF NOT EXISTS idx_fact_tx_merchant ON fact_transactions(merchant_key);
CREATE INDEX IF NOT EXISTS idx_fact_tx_event_ts ON fact_transactions(event_timestamp);
CREATE INDEX IF NOT EXISTS idx_fact_tx_flagged ON fact_transactions(is_flagged) WHERE is_flagged = TRUE;

-- -----------------------------------------------------------------------------
-- fact_daily_aggregates: Pre-aggregated daily metrics
-- Grain: One row per day x dimension combination
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS fact_daily_aggregates (
    aggregate_key BIGINT PRIMARY KEY,
    time_key INTEGER REFERENCES dim_time(time_key),
    
    -- Aggregation dimensions (nullable for different grain levels)
    merchant_category VARCHAR(50),
    payment_method VARCHAR(50),
    country_code VARCHAR(2),
    transaction_type VARCHAR(50),
    
    -- Measures
    transaction_count INTEGER NOT NULL,
    unique_users INTEGER NOT NULL,
    unique_merchants INTEGER NOT NULL,
    
    total_amount_usd DECIMAL(18, 2) NOT NULL,
    avg_amount_usd DECIMAL(18, 2) NOT NULL,
    min_amount_usd DECIMAL(18, 2) NOT NULL,
    max_amount_usd DECIMAL(18, 2) NOT NULL,
    
    total_fees_usd DECIMAL(18, 2) DEFAULT 0,
    
    flagged_count INTEGER DEFAULT 0,
    fraud_rate DECIMAL(8, 6),
    avg_risk_score DECIMAL(5, 2),
    
    -- Metadata
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_fact_daily_time ON fact_daily_aggregates(time_key);


-- ============================================================================
-- VIEWS FOR COMMON ANALYTICS QUERIES
-- ============================================================================

-- -----------------------------------------------------------------------------
-- v_transaction_details: Denormalized view for easy querying
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW v_transaction_details AS
SELECT 
    ft.transaction_id,
    ft.transaction_type,
    ft.amount,
    ft.currency,
    ft.amount_usd,
    ft.risk_score,
    ft.is_flagged,
    ft.event_timestamp,
    
    -- Time dimension
    dt.date_value AS transaction_date,
    dt.year,
    dt.quarter,
    dt.month,
    dt.month_name,
    dt.day_name,
    dt.is_weekend,
    
    -- User dimension
    du.user_id,
    du.user_segment,
    du.risk_tier AS user_risk_tier,
    
    -- Merchant dimension
    dm.merchant_id,
    dm.merchant_name,
    dm.merchant_category,
    dm.risk_tier AS merchant_risk_tier,
    
    -- Payment dimension
    dp.payment_method_name,
    dp.payment_type,
    
    -- Location dimension
    dl.country_name,
    dl.region_name,
    dl.city,
    
    -- Status dimension
    ds.status_name,
    ds.status_category

FROM fact_transactions ft
LEFT JOIN dim_time dt ON ft.time_key = dt.time_key
LEFT JOIN dim_users du ON ft.user_key = du.user_key
LEFT JOIN dim_merchants dm ON ft.merchant_key = dm.merchant_key
LEFT JOIN dim_payment_method dp ON ft.payment_method_key = dp.payment_method_key
LEFT JOIN dim_location dl ON ft.location_key = dl.location_key
LEFT JOIN dim_transaction_status ds ON ft.status_key = ds.status_key;


-- -----------------------------------------------------------------------------
-- v_merchant_performance: Merchant analytics view
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW v_merchant_performance AS
SELECT 
    dm.merchant_id,
    dm.merchant_name,
    dm.merchant_category,
    dm.risk_tier,
    
    COUNT(ft.transaction_key) AS transaction_count,
    COUNT(DISTINCT ft.user_key) AS unique_customers,
    SUM(ft.amount_usd) AS total_revenue_usd,
    AVG(ft.amount_usd) AS avg_transaction_usd,
    SUM(CASE WHEN ft.is_flagged THEN 1 ELSE 0 END) AS flagged_count,
    AVG(ft.risk_score) AS avg_risk_score,
    
    ROUND(
        SUM(CASE WHEN ft.is_flagged THEN 1 ELSE 0 END)::DECIMAL / 
        NULLIF(COUNT(ft.transaction_key), 0) * 100, 
        4
    ) AS fraud_rate_pct

FROM dim_merchants dm
LEFT JOIN fact_transactions ft ON dm.merchant_key = ft.merchant_key
GROUP BY dm.merchant_key, dm.merchant_id, dm.merchant_name, dm.merchant_category, dm.risk_tier;


-- -----------------------------------------------------------------------------
-- v_user_behavior: User analytics view
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW v_user_behavior AS
SELECT 
    du.user_id,
    du.user_segment,
    du.risk_tier,
    
    COUNT(ft.transaction_key) AS transaction_count,
    COUNT(DISTINCT ft.merchant_key) AS unique_merchants,
    SUM(ft.amount_usd) AS total_spend_usd,
    AVG(ft.amount_usd) AS avg_transaction_usd,
    MIN(ft.event_timestamp) AS first_transaction,
    MAX(ft.event_timestamp) AS last_transaction,
    
    SUM(CASE WHEN ft.is_flagged THEN 1 ELSE 0 END) AS flagged_count,
    AVG(ft.risk_score) AS avg_risk_score

FROM dim_users du
LEFT JOIN fact_transactions ft ON du.user_key = ft.user_key
GROUP BY du.user_key, du.user_id, du.user_segment, du.risk_tier;


-- ============================================================================
-- UTILITY PROCEDURES
-- ============================================================================

-- Note: DuckDB doesn't support stored procedures, but these can be run as scripts
-- For PostgreSQL, wrap these in CREATE PROCEDURE statements

-- Generate time dimension data for a date range
-- Run this as a standalone script:
/*
INSERT INTO dim_time
SELECT 
    CAST(strftime(d, '%Y%m%d') AS INTEGER) AS time_key,
    d AS date_value,
    EXTRACT(YEAR FROM d) AS year,
    EXTRACT(QUARTER FROM d) AS quarter,
    EXTRACT(MONTH FROM d) AS month,
    strftime(d, '%B') AS month_name,
    EXTRACT(WEEK FROM d) AS week_of_year,
    EXTRACT(DAY FROM d) AS day_of_month,
    EXTRACT(ISODOW FROM d) AS day_of_week,
    strftime(d, '%A') AS day_name,
    EXTRACT(ISODOW FROM d) >= 6 AS is_weekend,
    d = LAST_DAY(d) AS is_month_end,
    EXTRACT(MONTH FROM d) IN (3, 6, 9, 12) AND d = LAST_DAY(d) AS is_quarter_end,
    EXTRACT(YEAR FROM d) AS fiscal_year,
    EXTRACT(QUARTER FROM d) AS fiscal_quarter,
    strftime(d, '%Y-%m') AS year_month,
    strftime(d, '%Y') || '-Q' || EXTRACT(QUARTER FROM d) AS year_quarter
FROM generate_series(
    DATE '2020-01-01', 
    DATE '2030-12-31', 
    INTERVAL '1 DAY'
) AS d
ON CONFLICT (time_key) DO NOTHING;
*/
