-- Run once on the warehouse database as the owner/admin role (after sql/init_warehouse.sql)
-- to create a least-privilege read-only user for the Streamlit dashboard.
-- Replace 'REPLACE_WITH_STRONG_PASSWORD' before executing.

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'dashboard_reader') THEN
        CREATE ROLE dashboard_reader LOGIN PASSWORD 'REPLACE_WITH_STRONG_PASSWORD';
    END IF;
END
$$;

REVOKE ALL ON SCHEMA public FROM dashboard_reader;
REVOKE ALL ON SCHEMA raw, staging FROM dashboard_reader;

GRANT USAGE ON SCHEMA analytics, analytics_candidate, ops TO dashboard_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA analytics TO dashboard_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA analytics_candidate TO dashboard_reader;
GRANT SELECT ON ops.publish_log TO dashboard_reader;

-- Preserve SELECT across dbt rebuilds and atomic schema swaps between analytics and analytics_candidate.
ALTER DEFAULT PRIVILEGES IN SCHEMA analytics GRANT SELECT ON TABLES TO dashboard_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA analytics_candidate GRANT SELECT ON TABLES TO dashboard_reader;
