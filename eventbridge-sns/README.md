# EventBridgeSnsDemo

Independent pipeline, with no references to the existing demo's resources:

```text
EventBridgeSnsDemo-AlertsTable (DynamoDB, alertInstanceId string partition key)
  -> DynamoDB Stream (NEW_IMAGE)
  -> EventBridgeSnsDemo-Pipe (INSERT and MODIFY only)
  -> EventBridgeSnsDemo-Topic (SNS Standard)
  -> EventBridgeSnsDemo-Queue (SQS Standard)
  -> EventBridgeSnsDemo-Writer (Lambda)
  -> eventbridgesnsdemo-<account>-<region>-alerts (S3)
```

`REMOVE` events are excluded by the Pipe before SNS. Both inserts and updates
produce new archive records, even for the same DynamoDB key. Updates never
replace earlier archived versions. SNS uses raw delivery to SQS.

All configurable resource names include `EventBridgeSnsDemo`. The bucket uses
lowercase `eventbridgesnsdemo` because S3 prohibits uppercase names. Streams,
subscriptions and event-source mappings have AWS-generated identifiers.
The CloudFormation stack and its resource tags identify pipeline ownership.

## Item fields

The table uses `alertInstanceId` as its string partition key. The intended item
fields are `alertInstanceId`, `alertType`, `partyId`, `partyIssuerId`,
`originalDeliveryMedium`, `deliveryTarget`, `status`, `retryCount`, `createTs`,
`updatedTs`, `completedTs`, `messageStatus`, and `originalPayload`.
DynamoDB is schemaless beyond its key: the table does not enforce these
non-key fields or their types. Writers must supply the fields they need.

## Deploy and verify

Requires Node.js 22+, AWS CLI v2 and AWS credentials for the intended account.
The default Region is `us-east-2`. In PowerShell:

```powershell
npm.cmd ci
npm.cmd run typecheck
npm.cmd test
$env:AWS_REGION = "us-east-2"
npm.cmd run deploy
npm.cmd run smoke
```

The deploy command bundles the Lambda, validates the generated CloudFormation
template and creates/updates the `EventBridgeSnsDemo` stack. It prints resource
outputs on success. Existing unrelated resources are not reused or changed.
Deployment requires CloudFormation and provisioning permissions for DynamoDB,
Pipes, SNS, SQS, Lambda, S3, CloudWatch Logs and IAM, including `iam:PassRole`.
The generated template is in `dist/template.json`; the S3 SDK comes from the
Lambda Node.js runtime, while the DynamoDB unmarshalling utility is bundled.

The smoke test inserts five uniquely keyed items with the listed fields, updates each twice and deletes
all five: **5 INSERT, 10 MODIFY and 5 REMOVE** operations. It verifies all
15 exact inserted/updated images in multi-record S3 JSON, confirms that the source
items were deleted and checks the archive over an additional batching window.
It prints the archive S3 paths and
can take several minutes. Test archive records remain in S3.

## S3 format and batching

Each file is a JSON array with at most **5,000 item images**. Each record is
the unmarshalled DynamoDB `NewImage`, with no pipeline-added fields:

```json
[
  {"alertInstanceId":"example","status":"NEW","retryCount":0},
  {"alertInstanceId":"example","status":"RETRY","retryCount":1}
]
```

Paths are `events/YYYY-MM-DD/HH/000001.json`, `000002.json`, and so on,
using each event's creation hour in UTC. A new part is created when the
preceding part reaches 5,000 images.
DynamoDB images are unmarshalled; integers exceeding JavaScript's
safe numeric range are serialized as strings to preserve precision. DynamoDB
sets become JSON arrays.
Lambda collects up to 100 SQS messages for up to 60 seconds (subject to AWS's
invocation payload limit). It reads each affected hourly file, adds new records
and conditionally replaces it using S3 ETags (`IfMatch`), or creates it with
`IfNoneMatch`. Concurrent changes trigger bounded retries. Records arriving
in different invocations still accumulate in the same hourly parts. Late
records update their original hour.

Standard SNS/SQS provide at-least-once delivery without guaranteed order.
The writer deduplicates events within a single invocation, but retries or
redeliveries across invocations can produce duplicate images. Distinct
INSERT/MODIFY events for one item remain separate. Array order is not guaranteed
to match source order. Do not edit archive files outside this pipeline. Files
written in the previous event-ID-keyed format are converted to arrays when
they are next updated; older untouched files retain their original format.

The earlier `EventBridgeSnsDemo-Table` and
`eventbridgesnsdemo-<account>-<region>` bucket use the old key and archive
format. They are retained when the old stack is deleted; the new stack uses
separate names and does not migrate or delete that data.

This read/merge/write approach targets modest demo volumes. Every update reads
and rewrites the current part and scans earlier parts to find space, so
memory usage and S3 traffic grow with file size and event volume.
The writer has 512 MB memory and a 60-second timeout; SQS concurrency is capped
at two. For high volume, prefer immutable chunks plus downstream compaction.

## Operations and lifecycle

- Private, AES256-encrypted S3 bucket; SQS-managed encryption on all queues.
- Named least-privilege Pipe and writer roles; SNS queue access restricted to
  this topic. Logs are retained for 14 days.
- Separate `EventBridgeSnsDemo-PipeDlq`, `EventBridgeSnsDemo-SnsDeliveryDlq`
  and `EventBridgeSnsDemo-WriterDlq` queues capture exhausted delivery attempts.
  The writer retries invalid messages/S3 failures with partial batch responses;
  SQS redrives after five receives. Queues retain messages for 14 days.
- DynamoDB Streams retain only 24 hours. Monitor Pipe state, Lambda errors and
  all DLQ depths; prolonged outages can lose events.
- Resources incur charges and remain active until removed. Deleting the stack
  **retains the source table and archive bucket** to protect data. Retained
  resources require explicit cleanup before deploying a fresh stack with the
  same names. Do not run concurrent deployments.
