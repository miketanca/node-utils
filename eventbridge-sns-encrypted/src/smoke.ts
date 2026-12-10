import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { setTimeout as sleep } from "node:timers/promises";
import { DynamoDBClient, PutItemCommand, UpdateItemCommand, DeleteItemCommand, GetItemCommand, DescribeTableCommand, ScanCommand } from "@aws-sdk/client-dynamodb";
import { S3Client, ListObjectsV2Command, GetObjectCommand, GetBucketEncryptionCommand } from "@aws-sdk/client-s3";
import { marshall } from "@aws-sdk/util-dynamodb";
import { aws, outputs, region } from "./aws.js";

const out = outputs();
const started = new Date();
const runId = `EventBridgeSnsDemo-smoke-${randomUUID()}`;
const ids = Array.from({ length: 5 }, (_, i) => `${runId}-${i}`);
const assumed = aws<{ Credentials: { AccessKeyId: string; SecretAccessKey: string; SessionToken: string } }>(
  "sts", "assume-role", "--role-arn", out.TableRoleArn, "--role-session-name", "EventBridgeSnsDemo-Smoke",
);
const db = new DynamoDBClient({ region, credentials: {
  accessKeyId: assumed.Credentials.AccessKeyId, secretAccessKey: assumed.Credentials.SecretAccessKey,
  sessionToken: assumed.Credentials.SessionToken,
} });
const inspector = new DynamoDBClient({ region });
const s3 = new S3Client({ region });
const table = (await inspector.send(new DescribeTableCommand({ TableName: out.TableName }))).Table!;
assert.equal(table.SSEDescription?.KMSMasterKeyArn, out.TableKeyArn);
assert.equal(table.StreamSpecification?.StreamViewType, "NEW_IMAGE");
const topic = aws<{ Attributes: Record<string, string> }>("sns", "get-topic-attributes", "--topic-arn", out.TopicArn);
assert.equal(topic.Attributes.KmsMasterKeyId, out.TopicKeyArn);
const queue = aws<{ Attributes: Record<string, string> }>("sqs", "get-queue-attributes", "--queue-url", out.QueueUrl, "--attribute-names", "All");
assert.equal(queue.Attributes.KmsMasterKeyId, out.QueueKeyArn);
assert.notEqual(queue.Attributes.FifoQueue, "true");
const encryption = await s3.send(new GetBucketEncryptionCommand({ Bucket: out.BucketName }));
assert.equal(encryption.ServerSideEncryptionConfiguration?.Rules?.[0].ApplyServerSideEncryptionByDefault?.KMSMasterKeyID, out.ArchiveKeyArn);
const pipe = aws<{ CurrentState: string; SourceParameters: { FilterCriteria: { Filters: { Pattern: string }[] } }; TargetParameters: { InputTemplate: string } }>(
  "pipes", "describe-pipe", "--name", out.PipeName,
);
assert.equal(pipe.CurrentState, "RUNNING");
assert.deepEqual(JSON.parse(pipe.SourceParameters.FilterCriteria.Filters[0].Pattern), { eventName: ["INSERT", "MODIFY"] });
assert.equal(pipe.TargetParameters.InputTemplate, '{"NewImage": <$.dynamodb.NewImage>}');
await assert.rejects(db.send(new ScanCommand({ TableName: out.TableName, Limit: 1 })), { name: "AccessDeniedException" });
await assert.rejects(db.send(new GetItemCommand({
  TableName: "EventBridgeSnsDemo-UnrelatedTable", Key: marshall({ alertInstanceId: "permission-check" }),
})), { name: "AccessDeniedException" });

const expected: Record<string, unknown>[] = [];
try {
  for (const alertInstanceId of ids) {
    let image = {
      alertInstanceId, alertType: "DEMO", partyId: "party-1", partyIssuerId: "issuer-1",
      originalDeliveryMedium: "EMAIL", deliveryTarget: "demo.invalid", status: "NEW", retryCount: 0,
      createTs: started.toISOString(), updatedTs: started.toISOString(), completedTs: "",
      messageStatus: "PENDING", originalPayload: '{"demo":true}',
    };
    await db.send(new PutItemCommand({ TableName: out.TableName, Item: marshall(image), ConditionExpression: "attribute_not_exists(alertInstanceId)" }));
    expected.push(image);
    for (let retryCount = 1; retryCount <= 2; retryCount++) {
      image = { ...image, retryCount, status: "UPDATED", updatedTs: new Date().toISOString() };
      await db.send(new UpdateItemCommand({
        TableName: out.TableName, Key: marshall({ alertInstanceId }),
        UpdateExpression: "SET #status = :status, retryCount = :count, updatedTs = :ts",
        ExpressionAttributeNames: { "#status": "status" },
        ExpressionAttributeValues: marshall({ ":status": image.status, ":count": retryCount, ":ts": image.updatedTs }),
      }));
      expected.push(image);
    }
    await db.send(new DeleteItemCommand({ TableName: out.TableName, Key: marshall({ alertInstanceId }) }));
    assert.equal((await db.send(new GetItemCommand({ TableName: out.TableName, Key: marshall({ alertInstanceId }), ConsistentRead: true }))).Item, undefined);
  }

  const paths = new Set<string>();
  async function readRecords() {
    const found: Record<string, unknown>[] = [];
    let token: string | undefined;
    do {
      const page = await s3.send(new ListObjectsV2Command({ Bucket: out.BucketName, Prefix: "events/", ContinuationToken: token }));
      for (const object of page.Contents ?? []) {
        if (!object.Key || !object.LastModified || object.LastModified < started) continue;
        const result = await s3.send(new GetObjectCommand({ Bucket: out.BucketName, Key: object.Key }));
        assert.equal(result.ServerSideEncryption, "aws:kms");
        assert.equal(result.SSEKMSKeyId, out.ArchiveKeyArn);
        const records: unknown = JSON.parse(await result.Body!.transformToString());
        assert.ok(Array.isArray(records), "S3 file must contain an array");
        for (const record of records) {
          assert.ok(record && typeof record === "object" && !Array.isArray(record), "Each image must be an object");
          if (ids.includes(record.alertInstanceId)) {
            assert.ok(expected.some(image => isDeepStrictEqual(record, image)),
            "Unexpected or pipeline-enhanced archived image");
            found.push(record);
            paths.add(`s3://${out.BucketName}/${object.Key}`);
          }
        }
      }
      token = page.NextContinuationToken;
    } while (token);
    return found;
  }

  const deadline = Date.now() + 300_000;
  let found: Record<string, unknown>[] = [];
  while (Date.now() < deadline) {
    found = await readRecords();
    if (expected.every(image => found.some(record => record.alertInstanceId === image.alertInstanceId && record.retryCount === image.retryCount))) break;
    await sleep(5000);
  }
  assert.ok(expected.every(image => found.some(record => record.alertInstanceId === image.alertInstanceId && record.retryCount === image.retryCount)),
    `Expected 15 distinct INSERT/MODIFY images, found ${found.length}`);

  // SNS publish metrics prove REMOVE never reached SNS, rather than merely being rejected by Lambda.
  let published = 0;
  const metricDeadline = Date.now() + 240_000;
  do {
    await sleep(15_000);
    const metric = aws<{ Datapoints: { Sum: number }[] }>("cloudwatch", "get-metric-statistics",
      "--namespace", "AWS/SNS", "--metric-name", "NumberOfMessagesPublished",
      "--dimensions", `Name=TopicName,Value=${out.TopicArn.split(":").at(-1)}`,
      "--start-time", new Date(started.getTime() - 60_000).toISOString(),
      "--end-time", new Date().toISOString(), "--period", "60", "--statistics", "Sum");
    published = metric.Datapoints.reduce((sum, point) => sum + point.Sum, 0);
    if (published >= 15 && Date.now() - started.getTime() >= 90_000) break;
  } while (Date.now() < metricDeadline);
  assert.equal(published, 15, "Only the 5 INSERT and 10 MODIFY events may be published to SNS");
  found = await readRecords();
  assert.equal(found.length, 15, "Fresh demo should archive exactly 15 images");
  const finalQueue = aws<{ Attributes: Record<string, string> }>("sqs", "get-queue-attributes", "--queue-url", out.QueueUrl,
    "--attribute-names", "ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible");
  assert.equal(finalQueue.Attributes.ApproximateNumberOfMessages, "0");
  assert.equal(finalQueue.Attributes.ApproximateNumberOfMessagesNotVisible, "0");
  console.log(JSON.stringify({
    result: "PASS", inserted: 5, modified: 10, removed: 5, archived: found.length,
    snsPublished: published, encryption: "Four dedicated CMKs verified; S3 objects verified aws:kms",
    leastPrivilege: "Table role denied Scan and access to an unrelated table",
    paths: [...paths],
  }, null, 2));
} finally {
  for (const alertInstanceId of ids) {
    const item = await db.send(new GetItemCommand({ TableName: out.TableName, Key: marshall({ alertInstanceId }), ConsistentRead: true }));
    if (item.Item) await db.send(new DeleteItemCommand({ TableName: out.TableName, Key: marshall({ alertInstanceId }) }));
  }
}
