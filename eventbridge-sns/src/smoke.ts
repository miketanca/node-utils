import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import {
  DynamoDBClient, PutItemCommand, UpdateItemCommand, DeleteItemCommand,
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
const id = `${PREFIX}-smoke-${randomUUID()}`;
const TableName = `${PREFIX}-Table`;
const Key = { id: { S: id } };
const started = new Date();
const prefix = `events/${started.toISOString().slice(0, 10)}/`;
try {
  await dynamo.send(new PutItemCommand({
    TableName, Item: { ...Key, version: { N: "1" } },
  }));
  await dynamo.send(new UpdateItemCommand({
    TableName, Key, UpdateExpression: "SET #v = :v",
    ExpressionAttributeNames: { "#v": "version" },
    ExpressionAttributeValues: { ":v": { N: "2" } },
  }));
  await dynamo.send(new DeleteItemCommand({ TableName, Key }));
  console.log(`Checking INSERT + MODIFY and excluded REMOVE for ${id}`);
  const deadline = Date.now() + 300_000;
  const matches = new Map<string, { eventName: string; newImage: { version: number } }>();
  const files = new Map<string, string>();
  let multiRecordFile = false;
  let observedAt: number | undefined;
  let verified = false;
  while (Date.now() < deadline) {
    let token: string | undefined;
    do {
      const page = await s3.send(new ListObjectsV2Command({
        Bucket: bucket, Prefix: prefix, ContinuationToken: token,
      }));
      token = page.NextContinuationToken;
      for (const object of page.Contents ?? []) {
        if (!object.Key || !object.LastModified || object.LastModified < started ||
          (object.ETag && files.get(object.Key) === object.ETag)) continue;
        const result = await s3.send(new GetObjectCommand({ Bucket: bucket, Key: object.Key }));
        if (!result.Body) throw new Error("S3 returned an empty body");
        const records = JSON.parse(await result.Body.transformToString());
        assert.ok(Array.isArray(records), "S3 file must be a JSON array");
        for (const record of records) {
          if (record.keys?.id !== id) continue;
          assert.notEqual(record.eventName, "REMOVE", "REMOVE reached S3");
          matches.set(record.eventID, record);
          multiRecordFile ||= records.length > 1;
        }
        if (object.ETag) files.set(object.Key, object.ETag);
      }
    } while (token);
    if (matches.size >= 2) {
      observedAt ??= Date.now();
      // Observe a second batching window to catch an incorrectly delivered delete.
      if (Date.now() - observedAt >= 75_000) {
        assert.equal(matches.size, 2);
        assert.deepEqual([...matches.values()].map((record) =>
          [record.eventName, record.newImage.version]).sort(), [["INSERT", 1], ["MODIFY", 2]]);
        assert.ok(multiRecordFile, "Expected a multi-record JSON file");
        verified = true;
        console.log("PASS: INSERT and MODIFY archived in batched JSON; REMOVE excluded.");
        break;
      }
    }
    await new Promise((resolve) => setTimeout(resolve, 5000));
  }
  if (!verified) {
    throw new Error(`Timed out verifying pipeline (${matches.size}/2 expected records found)`);
  }
} finally {
  try {
    await dynamo.send(new DeleteItemCommand({ TableName, Key }));
  } finally {
    dynamo.destroy();
    s3.destroy();
  }
}
