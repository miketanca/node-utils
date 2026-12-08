import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import {
  DynamoDBClient, PutItemCommand, UpdateItemCommand, DeleteItemCommand, GetItemCommand,
} from "@aws-sdk/client-dynamodb";
import { S3Client, ListObjectsV2Command, GetObjectCommand } from "@aws-sdk/client-s3";
import { PREFIX } from "./infrastructure.js";

const region = process.env.AWS_REGION ?? process.env.AWS_DEFAULT_REGION ?? "us-east-2";
const output: unknown = JSON.parse(execFileSync("aws", [
  "cloudformation", "describe-stacks", "--stack-name", PREFIX,
  "--region", region, "--query", "Stacks[0].Outputs", "--output", "json", "--no-cli-pager",
], { encoding: "utf8" }));
if (!Array.isArray(output)) throw new Error("Missing stack outputs");
const bucket = output.find((item: { OutputKey?: string }) => item.OutputKey === "BucketName")?.OutputValue;
if (typeof bucket !== "string") throw new Error("Missing bucket output");
const dynamo = new DynamoDBClient({ region });
const s3 = new S3Client({ region });
const runId = `${PREFIX}-smoke-${randomUUID()}`;
const ids = new Set(Array.from({ length: 5 }, (_, index) => `${runId}-${index + 1}`));
const TableName = `${PREFIX}-Table`;
const keys = [...ids].map((id) => ({ id: { S: id } }));
const started = new Date();
const expected = [...ids].flatMap((id) => [1, 2, 3].map((version) =>
  `${id}|${version === 1 ? "INSERT" : "MODIFY"}|${version}`)).sort();
try {
  await Promise.all(keys.map((Key) => dynamo.send(new PutItemCommand({
    TableName, Item: { ...Key, version: { N: "1" } },
  }))));
  for (const version of [2, 3]) {
    await Promise.all(keys.map((Key) => dynamo.send(new UpdateItemCommand({
      TableName, Key, UpdateExpression: "SET #v = :v",
      ExpressionAttributeNames: { "#v": "version" },
      ExpressionAttributeValues: { ":v": { N: String(version) } },
    }))));
  }
  await Promise.all(keys.map((Key) => dynamo.send(new DeleteItemCommand({ TableName, Key }))));
  await Promise.all(keys.map(async (Key) => {
    const result = await dynamo.send(new GetItemCommand({ TableName, Key, ConsistentRead: true }));
    assert.equal(result.Item, undefined, `Test item ${Key.id.S} was not deleted`);
  }));
  console.log(`Run ${runId}: performed 5 INSERT, 10 MODIFY and 5 REMOVE operations.`);
  console.log(`Checking all ${expected.length} INSERT/MODIFY versions in S3 and excluded REMOVE events.`);
  const deadline = Date.now() + 300_000;
  const matches = new Map<string, {
    eventName: string; keys: { id: string }; newImage: { id: string; version: number };
  }>();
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
        const records = JSON.parse(await result.Body.transformToString());
        assert.ok(Array.isArray(records), "S3 file must be a JSON array");
        const relevant = records.filter((record) => ids.has(record.keys?.id));
        for (const record of relevant) {
          assert.notEqual(record.eventName, "REMOVE", "REMOVE reached S3");
          assert.equal(typeof record.eventID, "string", "Missing eventID");
          assert.equal(record.newImage?.id, record.keys.id, "Incorrect archived item image");
          matches.set(record.eventID, record);
          archiveKeys.add(object.Key);
        }
        multiRecordFile ||= relevant.length > 1;
        if (object.ETag) files.set(object.Key, object.ETag);
      }
    } while (token);
    if (matches.size >= expected.length) {
      observedAt ??= Date.now();
      // Observe a second batching window to catch an incorrectly delivered delete.
      if (Date.now() - observedAt >= 75_000) {
        assert.equal(matches.size, expected.length);
        assert.deepEqual([...matches.values()].map((record) =>
          `${record.keys.id}|${record.eventName}|${record.newImage.version}`).sort(), expected);
        assert.ok(multiRecordFile, "Expected a multi-record JSON file");
        verified = true;
        console.log("PASS: 5 INSERT + 10 MODIFY records archived; all 5 REMOVE events excluded.");
        console.log("Verified versions 1, 2 and 3 for each of 5 items; source items are deleted.");
        for (const key of archiveKeys) console.log(`Archive: s3://${bucket}/${key}`);
        break;
      }
    }
    await new Promise((resolve) => setTimeout(resolve, 5000));
  }
  if (!verified) {
    throw new Error(`Timed out verifying pipeline (${matches.size}/${expected.length} expected records found)`);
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
