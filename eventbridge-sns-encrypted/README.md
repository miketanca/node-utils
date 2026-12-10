# EventBridgeSnsDemo (CMK encrypted)

Brand-new, independent resources:

```text
EventBridgeSnsDemo-Table (DynamoDB, NEW_IMAGE stream)
  -> EventBridgeSnsDemo-Pipe (INSERT / MODIFY only)
  -> EventBridgeSnsDemo-Topic (SNS Standard)
  -> EventBridgeSnsDemo-Queue (SQS Standard, raw SNS delivery)
  -> EventBridgeSnsDemo-Writer (Lambda)
  -> eventbridgesnsdemo-<account>-<region>-encrypted (S3)
```

All configurable names include `EventBridgeSnsDemo`; S3 requires lowercase.
AWS assigns stream, subscription and event-source-mapping identifiers.
Four separate, rotating CMKs are identified by `EventBridgeSnsDemo` Name tags.
No existing resources are reused.

## Records

The string partition key is `alertInstanceId`. Intended attributes:
`alertInstanceId`, `alertType`, `partyId`, `partyIssuerId`,
`originalDeliveryMedium`, `deliveryTarget`, `status`, `retryCount`,
`createTs`, `updatedTs`, `completedTs`, `messageStatus`, `originalPayload`.
DynamoDB does not enforce non-key columns; supply them when writing items.

The Pipe excludes REMOVE and sends **only NewImage**, without enrichment,
inside a single `NewImage` transport field. EventBridge requires this JSON
wrapper to preserve quotes when transforming an object. Lambda removes the
wrapper, unmarshals each image and writes a JSON array per SQS batch:

```json
[
  {"alertInstanceId":"example","status":"NEW","retryCount":0},
  {"alertInstanceId":"example","status":"UPDATED","retryCount":1}
]
```

There are no event envelopes, pipeline fields, or ID-keyed objects. Original
nested attributes remain nested; the pipeline does not reshape source data.
Large integers beyond JavaScript's safe range become strings, sets become
arrays, and binary values become base64. File names under `events/YYYY-MM-DD/`
are hashes of SQS message IDs, not alert IDs. Up to ten records are batched for
five seconds. No read/merge/append or compaction is performed.

Standard delivery is at least once and ordering is not guaranteed. Retries
with the same batch on the same UTC day overwrite the same file; changed
batches, cross-day retries or SNS redelivery can create duplicates. This is
not an exactly-once archive.

## Least privilege and encryption

- `EventBridgeSnsDemo-TableRole`: only PutItem, UpdateItem, DeleteItem and
  GetItem on this table, plus service-scoped access to its CMK. Only the
  deploying IAM identity may assume it. DynamoDB tables have no execution
  role; this is the dedicated **table writer** role.
- `EventBridgeSnsDemo-PipeRole`: only read this stream, publish this topic
  and use its CMK through SNS. It also needs direct Decrypt on the table CMK
  for Pipes' source-key validation; this call has no service/encryption-context
  restriction, so it is scoped to the exact role, key and caller account.
  Trust restricted to this Pipe/account.
- `EventBridgeSnsDemo-LambdaRole`: only consume this queue, decrypt its CMK
  through SQS, put objects under this bucket's `events/` prefix, generate
  data keys through S3, and write its pre-created log group. No table access,
  S3 reads/listing/deletion, broad managed policies or unrelated resources.
  Lambda's standard service trust is used; Lambda execution-role assumption
  does not supply a function SourceArn for a reliable trust restriction.
- SNS may send only to this queue, with topic/account conditions. Its SQS
  key access is restricted to this queue's encryption context and SQS service.
- All four data stores use dedicated CMKs. The bucket is private, blocks
  public access, disables ACLs, requires TLS, and rejects writes without the
  exact archive CMK. No wildcard Allow principals are used. KMS policies
  require `Resource: "*"` to mean the key containing the policy, not all keys.
- The deploying identity administers these keys and can read archive data
  through S3 for verification. It has no direct key decrypt grant.

## Deploy and test

Requires Node.js 24+, AWS CLI v2, and AWS provisioning credentials. Use a
stable IAM user identity, not a temporary STS session ARN, for CMK ownership.
The default region is `us-east-2`.

```powershell
npm.cmd ci
npm.cmd run typecheck
npm.cmd test
$env:AWS_REGION = "us-east-2"
npm.cmd run deploy
npm.cmd run smoke
```

Deployment bundles Lambda and validates/creates the `EventBridgeSnsDemo`
CloudFormation stack. Generated template: `dist/template.json`. Provisioning
requires CloudFormation, IAM/PassRole, KMS and the pipeline services.

Smoke testing uses the table role to insert five items with all listed fields,
update each twice, and delete them. It verifies 15 exact flat images in S3,
the configured four CMKs and object encryption, an empty queue, and SNS
publish metrics showing only 15 messages (REMOVE excluded before SNS).
It also verifies the table role cannot Scan or access an unrelated table.
Allow several minutes for delivery and CloudWatch metrics. Run against a
quiet pipeline; unrelated writes affect the SNS metric assertion. Test items
are cleaned up; their archived JSON remains.

## Lifecycle

Resources remain deployed and incur charges, including four CMKs.
Stack deletion retains the table, bucket and CMKs to protect archived data.
Other resources are removed. Retained names prevent a fresh deployment with
the same names until explicitly handled.

This is intentionally a simple demo, with no extra DLQs or monitoring
resources. Invalid messages and S3 failures are logged and returned as
partial batch failures; SQS retries until its 14-day retention expires.
Pipe retries are bounded to three attempts and the 24-hour stream retention.
Monitor Pipe state, Lambda errors and queue depth; exhausted retries or
long outages can lose records.
