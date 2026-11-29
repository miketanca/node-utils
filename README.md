# DynamoDB stream archive

The `test` table stream sends INSERT, MODIFY and REMOVE events through SQS to a
second Lambda, which archives unmarshalled keys and old/new images in S3.

## Deploy

Use AWS credentials for the intended account, then run on Windows:

```powershell
npm run typecheck
npm test
$env:AWS_REGION = "us-east-2"
npm run deploy
```

The deployment requires the existing `test` table. It enables
`NEW_AND_OLD_IMAGES` streams if disabled, but refuses to replace a stream using
another view type. Credentials must permit DynamoDB stream configuration,
IAM role/policy management and `iam:PassRole`, Lambda deployment/mappings,
SQS provisioning, S3 provisioning, and STS identity lookup.

Deployment creates missing resources and updates existing pipeline configuration:

- `test-table-stream-handler` and `test-table-sqs-s3-handler` Lambdas and roles.
- `test-table-stream-events` queue, encrypted with SQS-managed encryption.
- `test-table-stream-events-dlq`, with redrive after five receives.
- Private, AES256-encrypted bucket
  `test-table-stream-events-<account-id>-<region>`.
- DynamoDB and SQS event-source mappings with partial batch failure reporting.

The writer starts before the stream producer is updated. New stream mappings
start at `TRIM_HORIZON` to include available stream history; existing mappings
keep their checkpoints. Re-running deployment does not create duplicate mappings.
The stream Lambda uses `QUEUE_URL`; the writer uses `BUCKET_NAME`.

## Hourly files and delivery

There is one JSONL object per **UTC event creation hour**, not processing hour:

```text
events/2026-11-25/14.jsonl
events/2026-11-25/15.jsonl
```

Each line contains `eventID`, `eventName`, `eventSourceARN`,
`approximateCreationDateTime` (Unix seconds), `keys`, `newImage`, and `oldImage`
(images absent from the source record are omitted).

S3 does not support append for these objects. The writer reads the current hour
file, deduplicates by DynamoDB `eventID`, and conditionally replaces it using
ETags (`IfMatch`) or creates it with `IfNoneMatch`. Concurrent changes trigger
bounded retries; exhausted retries or other errors return SQS partial failures.
Late events update their original hour. Lines are not guaranteed to be globally
ordered. Do not write to the archive objects outside this pipeline.

This read/merge/write approach targets modest volumes: each update reads and
rewrites the entire hour, so memory usage and S3 traffic grow with the hourly
file size. The writer has 512 MB memory, a 300-second timeout and maximum SQS
concurrency of two. For high-volume streams, use immutable chunks plus a
compaction job instead. No automatic archival retention/deletion is configured.

The queue visibility timeout is 1,800 seconds; queue and DLQ retention are
14 days. Monitor both Lambda error logs and DLQ depth; redrive failed messages
after resolving errors. DynamoDB streams retain records for only 24 hours, so
producer outages beyond that window can lose events. Resources incur AWS
charges and remain deployed until explicitly removed.

## DynamoDB to Redshift (AWS-managed zero-ETL)

This separate pipeline replicates **current table state**, including updates and
deletes, into Redshift using AWS-managed zero-ETL. It does **not** read DynamoDB
Streams or append an audit log. AWS performs an initial full export followed by
incremental exports, typically every **15-30 minutes**. There is no custom
Lambda, SQS queue or S3 staging bucket to deploy. Existing archive pipelines
are unchanged.

### Prerequisites

- An existing ACTIVE DynamoDB table and an available Redshift Serverless
  workgroup or supported provisioned cluster, in the **same account and Region**
  as the deployment credentials. This script does not provision a warehouse.
- Enable `enable_case_sensitive_identifier=true` on the warehouse first.
  For Serverless, use:

  ```powershell
  aws redshift-serverless update-workgroup --region us-east-2 --workgroup-name analytics --config-parameters parameterKey=enable_case_sensitive_identifier,parameterValue=true
  ```

  Wait for the workgroup to become available. For a provisioned cluster, use a
  custom parameter group with this setting, apply it and reboot the cluster.
  The deployer checks configuration and will not reboot or change shared
  warehouse parameters.
- AWS-owned DynamoDB encryption or a customer-managed KMS key. AWS-managed
  keys such as `alias/aws/dynamodb` are not supported by zero-ETL. For a
  customer-managed key, configure the Redshift service's decrypt permissions
  before deploying; the deployer validates key ownership but does not change
  KMS policies.
- Data API access using a Redshift **superuser** that can read integration
  system views and create databases. Serverless can use IAM credentials;
  provisioned clusters require a database user or a Secrets Manager secret ARN.
  Never put passwords or access keys in source or environment examples.
- Deployment IAM permissions for STS `GetCallerIdentity`; DynamoDB
  `DescribeTable`, `DescribeContinuousBackups`, `UpdateContinuousBackups`,
  `GetResourcePolicy`, `PutResourcePolicy`; Redshift `DescribeIntegrations`,
  `CreateIntegration`, `CreateInboundIntegration`, `GetResourcePolicy`,
  `PutResourcePolicy`; and Redshift Data API `ExecuteStatement`,
  `DescribeStatement`, `GetStatementResult`, `CancelStatement`.
  Serverless also needs `GetWorkgroup`, `GetNamespace` and, for IAM authentication,
  `GetCredentials`. Provisioned clusters need `DescribeClusters`,
  `DescribeClusterParameters` and, for IAM authentication, `GetClusterCredentials`.
  Secret authentication needs `secretsmanager:GetSecretValue`; customer-managed
  source keys need `kms:DescribeKey`, plus decrypt access on applicable keys.
  Scope permissions to the intended resources where supported.

### Deploy

Set non-secret identifiers explicitly; there are no default source or target:

```powershell
$env:AWS_REGION = "us-east-2"
$env:DYNAMODB_TABLE_NAME = "test"
$env:REDSHIFT_TARGET_ARN = "arn:aws:redshift-serverless:us-east-2:123456789012:namespace/11111111-1111-1111-1111-111111111111"
$env:REDSHIFT_WORKGROUP_NAME = "analytics"
$env:REDSHIFT_DATABASE = "dynamodb_replica" # new database dedicated to replication
$env:REDSHIFT_ADMIN_DATABASE = "dev"        # existing database for Data API commands
$env:REDSHIFT_INTEGRATION_NAME = "test-redshift"
npm run deploy:redshift
```

For a provisioned cluster, unset `REDSHIFT_WORKGROUP_NAME`, set
`REDSHIFT_CLUSTER_IDENTIFIER` and `REDSHIFT_DB_USER`, and use its
`arn:aws:redshift:<region>:<account>:namespace:<uuid>` as `REDSHIFT_TARGET_ARN`.
The target is a **namespace ARN**, not a workgroup or cluster ARN.
For either warehouse type, `REDSHIFT_SECRET_ARN` selects secret authentication
instead; unset `REDSHIFT_DB_USER` when using it.

Deployment enables PITR if necessary, merges narrowly scoped service permissions
into existing DynamoDB and Redshift resource policies, creates or reuses the
integration, waits for it to become active, then runs
`CREATE DATABASE ... FROM INTEGRATION ...`. It refuses to reuse an unrelated
database or an integration name bound to another source/target. Replicated
schemas and tables are AWS-managed; the deployer does not invent a destination
table schema.

The command reports success only after the table state is `Synced`. Each
readiness phase defaults to a two-hour wait, configurable with
`REDSHIFT_MAX_WAIT_SECONDS`; SQL statements have a two-minute limit. On failure
or timeout, resources are retained and errors are surfaced. Inspect AWS status,
resolve the issue and rerun; existing integrations and database attachments are
reused. Do not run concurrent deployments or edit the target resource policy
during deployment: Redshift policy updates have no revision precondition.
DynamoDB policy writes use revision checks.

### Verify and operate

Run these queries as a superuser in the target warehouse:

```sql
SELECT integration_id, target_database, state, current_lag, total_tables_failed
FROM svv_integration;
SELECT target_database, schema_name, table_name, table_state, reason, table_rows
FROM svv_integration_table_state;
```

Query the discovered table in the dedicated destination database. For a live
smoke test, insert a uniquely keyed item into the source, wait for replication,
then update and delete it, checking the destination after each refresh. The
deployer does not mutate source data to perform this test.

Monitor integration errors, failed table states and replication lag. PITR,
exports, storage and Redshift compute incur charges. Resources and PITR remain
enabled until explicitly removed; deleting the integration stops replication
but does not remove the source table or warehouse. This pipeline is not
near-real-time streaming or a backup/audit history.

See AWS documentation for
[DynamoDB zero-ETL prerequisites and limitations](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/RedshiftforDynamoDB-zero-etl.html),
[warehouse case sensitivity](https://docs.aws.amazon.com/redshift/latest/mgmt/zero-etl-setting-up.case-sensitivity.html),
and [destination database creation](https://docs.aws.amazon.com/redshift/latest/mgmt/zero-etl-using.creating-db.html).
