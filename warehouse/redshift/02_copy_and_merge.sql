-- =============================================================================
-- Amazon Redshift Manifest-Controlled COPY & Idempotent MERGE Procedure
-- Prevents loading stale/superseded Delta Parquet files by reading ONLY the
-- committed snapshot manifest exported by storage/delta/manifest_exporter.py.
-- =============================================================================

BEGIN TRANSACTION;

TRUNCATE TABLE raw_staging.stg_transactions_load;

COPY raw_staging.stg_transactions_load
FROM 's3://${AWS_S3_LAKEHOUSE_BUCKET}/manifests/redshift_transactions.manifest.json'
IAM_ROLE '${AWS_REDSHIFT_IAM_ROLE_ARN}'
FORMAT AS PARQUET
MANIFEST;

-- Idempotent MERGE respecting updated_at + cdc_lsn ordering
MERGE INTO analytics_dw.fct_transactions
USING raw_staging.stg_transactions_load AS src
ON analytics_dw.fct_transactions.transaction_id = src.transaction_id
WHEN MATCHED AND (
    src.updated_at > analytics_dw.fct_transactions.updated_at
    OR (
        src.updated_at = analytics_dw.fct_transactions.updated_at
        AND src.cdc_lsn >= analytics_dw.fct_transactions.cdc_lsn
    )
) THEN UPDATE SET
    status = src.status,
    amount = src.amount,
    fee_amount = src.fee_amount,
    usd_equivalent_amount = src.usd_equivalent_amount,
    updated_at = src.updated_at,
    is_deleted = src.is_deleted,
    cdc_lsn = src.cdc_lsn
WHEN NOT MATCHED THEN INSERT (
    transaction_id, customer_id, source_account_id, destination_account_id,
    branch_id, merchant_id, transaction_type, channel, currency,
    amount, fee_amount, usd_equivalent_amount, status, event_time,
    updated_at, is_deleted, cdc_lsn
) VALUES (
    src.transaction_id, src.customer_id, src.source_account_id, src.destination_account_id,
    src.branch_id, src.merchant_id, src.transaction_type, src.channel, src.currency,
    src.amount, src.fee_amount, src.usd_equivalent_amount, src.status, src.event_time,
    src.updated_at, src.is_deleted, src.cdc_lsn
);

INSERT INTO governance.etl_run_history (
    run_id, batch_id, target_table, manifest_uri, delta_version,
    expected_row_count, expected_usd_total, status, completed_at
)
SELECT
    '${RUN_ID}',
    '${BATCH_ID}',
    'analytics_dw.fct_transactions',
    's3://${AWS_S3_LAKEHOUSE_BUCKET}/manifests/redshift_transactions.manifest.json',
    ${DELTA_VERSION},
    COUNT(*),
    COALESCE(SUM(usd_equivalent_amount), 0),
    'PUBLISHED',
    GETDATE()
FROM raw_staging.stg_transactions_load;

COMMIT TRANSACTION;
