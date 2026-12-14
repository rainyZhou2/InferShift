CREATE DATABASE IF NOT EXISTS analytics;

CREATE TABLE IF NOT EXISTS analytics.infershift
(
    tenant LowCardinality(String),
    scope LowCardinality(String),
    kind LowCardinality(String),
    event_id FixedString(64),
    version UInt64,
    at UInt64,
    payload String
)
ENGINE = ReplacingMergeTree(version)
ORDER BY (tenant, scope, kind, event_id);
