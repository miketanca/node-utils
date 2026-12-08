import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import {
  DynamoDBClient, PutItemCommand, UpdateItemCommand, DeleteItemCommand, GetItemCommand,
} from "@aws-sdk/client-dynamodb";
import { S3Client, ListObjectsV2Command, GetObjectCommand } from "@aws-sdk/client-s3";
import { marshall } from "@aws-sdk/util-dynamodb";
import { PREFIX } from "./infrastructure.js";

const region = process.env.AWS_REGION ?? process.env.AWS_DEFAULT_REGION ?? "us-east-2";
const output: unknown = JSON.parse(execFileSync("aws", [
  "cloudformation", "describe-stacks", "--stack-name", PREFIX,
  "--region", region, "--query", "Stacks[0].Outputs", "--output", "json", "--no-cli-pager",
], { encoding: "utf8" }));
if (!Array.isArray(output)) throw new Error("Missing stack outputs");
const bucket = output.find((item: { OutputKey?: string }) => item.OutputKey === "BucketName")?.OutputValue;
if (typeof bucket !== "string") throw new Error("Missing bucket output");
const TableName = output.find((item: { OutputKey?: string }) => item.OutputKey === "TableName")?.OutputValue;
if (typeof TableName !== "string") throw new Error("Missing table output");
const dynamo = new DynamoDBClient({ region });
const s3 = new S3Client({ region });
const runId = `${PREFIX}-smoke-${randomUUID()}`;
const ids = new Set(Array.from({ length: 5 }, (_, index) => `${runId}-${index + 1}`));
const keys = [...ids].map((id) => ({ alertInstanceId: { S: id } }));
const started = new Date();
const image = (alertInstanceId: string, retryCount: number) => ({
  alertInstanceId, alertType: "smoke-test", partyId: "test-party",
  partyIssuerId: "test-issuer", originalDeliveryMedium: "email",
  deliveryTarget: "smoke-test@example.invalid", status: retryCount === 0 ? "NEW" : "RETRY",
  retryCount, createTs: "2026-01-01T00:00:00Z",
  updatedTs: `2026-01-01T00:00:0${retryCount}Z`, completedTs: null,
  messageStatus: "PENDING", originalPayload: { runId },
});
const expected = [...ids].flatMap((id) => [0, 1, 2].map((retryCount) => image(id, retryCount)))
  .sort((a, b) => a.alertInstanceId.localeCompare(b.alertInstanceId) || a.retryCount - b.retryCount);
try {
  await Promise.all(keys.map((Key) => dynamo.send(new PutItemCommand({
    TableName, Item: marshall(image(Key.alertInstanceId.S, 0)),
  }))));
  for (const retryCount of [1, 2]) {
    await Promise.all(keys.map((Key) => dynamo.send(new UpdateItemCommand({
      TableName, Key, UpdateExpression: "SET retryCount = :count, #status = :status, updatedTs = :updated",
      ExpressionAttributeNames: { "#status": "status" },
      ExpressionAttributeValues: marshall({
        ":count": retryCount, ":status": "RETRY",
        ":updated": `2026-01-01T00:00:0${retryCount}Z`,
      }),
    }))));
  }
  await Promise.all(keys.map((Key) => dynamo.send(new DeleteItemCommand({ TableName, Key }))));
  await Promise.all(keys.map(async (Key) => {
    const result = await dynamo.send(new GetItemCommand({ TableName, Key, ConsistentRead: true }));
    assert.equal(result.Item, undefined, `Test item ${Key.alertInstanceId.S} was not deleted`);
  }));
  console.log(`Run ${runId}: performed 5 INSERT, 10 MODIFY and 5 REMOVE operations.`);
  console.log(`Checking all ${expected.length} INSERT/MODIFY versions in S3 and excluded REMOVE events.`);
  const deadline = Date.now() + 300_000;
  const matches = new Map<string, { alertInstanceId: string; retryCount: number }[]>();
  const files = new Map<string, string>();
  const archiveKeys = new Set<string>();
  let multiRecordFile = false;
  let observedAt: number | undefined;
  let verified = false;
  while (Date.now() < deadline) {
    let token: string | undefined;
    do {
      const page = await s3.send(new ListObjectsV2Command({
        Bucket: bucket, Prefix: "events/", ContinuationToken: token,
      }));
      token = page.NextContinuationToken;
      for (const object of page.Contents ?? []) {
        if (!object.Key || !object.LastModified || object.LastModified < started ||
          (object.ETag && files.get(object.Key) === object.ETag)) continue;
        const result = await s3.send(new GetObjectCommand({ Bucket: bucket, Key: object.Key }));
        if (!result.Body) throw new Error("S3 returned an empty body");
        const records: unknown = JSON.parse(await result.Body.transformToString());
        assert.ok(Array.isArray(records), "S3 file must be a JSON array");
        assert.ok(records.length <= 5000, "S3 file exceeds 5000 records");
        const relevant = records.filter((value: unknown): value is { alertInstanceId: string; retryCount: number } =>
          value !== null && typeof value === "object" && "alertInstanceId" in value &&
          typeof value.alertInstanceId === "string" && ids.has(value.alertInstanceId) &&
          "retryCount" in value && typeof value.retryCount === "number");
        matches.set(object.Key, relevant);
        if (relevant.length > 0) archiveKeys.add(object.Key);
        multiRecordFile ||= relevant.length > 1;
        if (object.ETag) files.set(object.Key, object.ETag);
      }
    } while (token);
    const images = [...matches.values()].flat();
    if (images.length >= expected.length) {
      observedAt ??= Date.now();
      // Observe a second batching window to catch an incorrectly delivered delete.
      if (Date.now() - observedAt >= 75_000) {
        assert.equal(images.length, expected.length);
        assert.deepEqual(images.sort((a, b) =>
          a.alertInstanceId.localeCompare(b.alertInstanceId) || a.retryCount - b.retryCount), expected);
        assert.ok(multiRecordFile, "Expected a multi-record JSON file");
        verified = true;
        console.log("PASS: 5 INSERT + 10 MODIFY records archived; all 5 REMOVE events excluded.");
        console.log("Verified all three item images for each of 5 items; source items are deleted.");
        for (const key of archiveKeys) console.log(`Archive: s3://${bucket}/${key}`);
        break;
      }
    }
    await new Promise((resolve) => setTimeout(resolve, 5000));
  }
  if (!verified) {
    throw new Error(`Timed out verifying pipeline (${[...matches.values()].flat().length}/${expected.length} expected records found)`);
  }
} finally {
  try {
    const results = await Promise.allSettled(keys.map((Key) =>
      dynamo.send(new DeleteItemCommand({ TableName, Key }))));
    const failures = results.filter((result) => result.status === "rejected");
    if (failures.length > 0) {
      throw new AggregateError(failures.map((result) => result.reason), "Failed to clean up smoke-test items");
    }
  } finally {
    dynamo.destroy();
    s3.destroy();
  }
}
