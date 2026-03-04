
-- Enable UUID extension
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- Main CDR table with partitioning
CREATE TABLE cdr (
    session_id UUID PRIMARY KEY,
    caller_id VARCHAR(20) NOT NULL,
    callee_id VARCHAR(20) NOT NULL,
    start_time TIMESTAMPTZ NOT NULL,
    end_time TIMESTAMPTZ NOT NULL,
    duration_seconds INTEGER NOT NULL,
    cost DECIMAL(10,4) NOT NULL,
    rate_applied DECIMAL(10,4) NOT NULL,
    created_at TIMESTAMPTZ DEFAULT NOW()
) PARTITION BY RANGE (start_time);

-- Create initial partitions
CREATE TABLE cdr_2024_01 PARTITION OF cdr
FOR VALUES FROM ('2024-01-01') TO ('2024-02-01');

CREATE TABLE cdr_2024_02 PARTITION OF cdr
FOR VALUES FROM ('2024-02-01') TO ('2024-03-01');

CREATE TABLE cdr_2024_03 PARTITION OF cdr
FOR VALUES FROM ('2024-03-01') TO ('2024-04-01');

CREATE TABLE cdr_2024_04 PARTITION OF cdr
FOR VALUES FROM ('2024-04-01') TO ('2024-05-01');

CREATE TABLE cdr_2024_05 PARTITION OF cdr
FOR VALUES FROM ('2024-05-01') TO ('2024-06-01');

CREATE TABLE cdr_2024_06 PARTITION OF cdr
FOR VALUES FROM ('2024-06-01') TO ('2024-07-01');

-- Indexes
CREATE INDEX idx_cdr_caller_time ON cdr(caller_id, start_time);
CREATE INDEX idx_cdr_start_time ON cdr(start_time);

-- Balance history table
CREATE TABLE balance_history (
    id BIGSERIAL PRIMARY KEY,
    account_id VARCHAR(20) NOT NULL,
    amount DECIMAL(10,4) NOT NULL,
    transaction_type VARCHAR(20) NOT NULL, -- 'reserve', 'charge', 'refund'
    session_id UUID,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX idx_balance_history_account ON balance_history(account_id, created_at);

-- Invoices table
CREATE TABLE invoices (
    id BIGSERIAL PRIMARY KEY,
    account_id VARCHAR(20) NOT NULL,
    billing_month DATE NOT NULL,
    total_minutes BIGINT NOT NULL DEFAULT 0,
    total_amount DECIMAL(10,4) NOT NULL DEFAULT 0,
    status VARCHAR(20) DEFAULT 'draft', -- draft, finalized, paid
    created_at TIMESTAMPTZ DEFAULT NOW(),
    paid_at TIMESTAMPTZ,
    UNIQUE(account_id, billing_month)
);

-- Function to create new partition automatically
CREATE OR REPLACE FUNCTION create_cdr_partition()
RETURNS void AS $$
DECLARE
    next_month date;
    partition_name text;
BEGIN
    next_month := date_trunc('month', NOW() + INTERVAL '1 month');
    partition_name := 'cdr_' || to_char(next_month, 'YYYY_MM');
    
    EXECUTE format('
        CREATE TABLE IF NOT EXISTS %I PARTITION OF cdr
        FOR VALUES FROM (%L) TO (%L)',
        partition_name,
        next_month,
        next_month + INTERVAL '1 month'
    );
END;
$$ LANGUAGE plpgsql;