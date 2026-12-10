import assert from "node:assert/strict";
import { test } from "node:test";
import type { SQSEvent } from "aws-lambda";
import { marshall } from "@aws-sdk/util-dynamodb";
import { createHandler, decodeImage } from "./writer.js";

function event(bodies: string[]): SQSEvent {
  return { Records: bodies.map((body, index) => ({
    messageId: `message-${index}`, body, receiptHandle: "handle",
    attributes: { ApproximateReceiveCount: "1", SentTimestamp: "1", SenderId: "sender", ApproximateFirstReceiveTimestamp: "1" },
    messageAttributes: {}, md5OfBody: "", eventSource: "aws:sqs", eventSourceARN: "queue", awsRegion: "us-east-2",
  })) };
}

test("archives inserted and modified images as flat array records, never ID-keyed or wrapped", async () => {
  const insert = { alertInstanceId: "same-id", status: "NEW", retryCount: 0, originalPayload: '{"real":true}' };
  const modify = { ...insert, status: "UPDATED", retryCount: 1 };
  const writes: { key: string; body: string }[] = [];
  const handler = createHandler(async (key, body) => { writes.push({ key, body }); });
  assert.deepEqual(await handler(event([insert, modify].map(item => JSON.stringify({ NewImage: marshall(item) })))), { batchItemFailures: [] });
  assert.equal(writes.length, 1);
  assert.deepEqual(JSON.parse(writes[0].body), [insert, modify]);
  assert.ok(!writes[0].key.includes("same-id"));
});

test("preserves source fields, nested payloads, sets and large number precision", () => {
  const image = {
    alertInstanceId: { S: "id" }, originalPayload: { M: { nested: { L: [{ BOOL: true }, { NULL: true }] } } },
    retryCount: { N: "9007199254740993" }, status: { SS: ["a", "b"] },
  };
  assert.deepEqual(decodeImage(JSON.stringify({ NewImage: image })), {
    alertInstanceId: "id", originalPayload: { nested: [true, null] }, retryCount: "9007199254740993", status: ["a", "b"],
  });
});

test("rejects stream/SNS envelopes, missing IDs and invalid attributes without archiving them", async () => {
  const bad = [JSON.stringify({ dynamodb: { NewImage: { alertInstanceId: { S: "id" } } } }),
    JSON.stringify({ Type: "Notification", Message: "{}" }), '{"NewImage":{}}', '{"NewImage":{"alertInstanceId":{"S":"id"},"status":{"N":"oops"}}}'];
  let writes = 0;
  const result = await createHandler(async () => { writes++; })(event(bad));
  assert.equal(writes, 0);
  assert.deepEqual(result.batchItemFailures, bad.map((_, index) => ({ itemIdentifier: `message-${index}` })));
});

test("S3 failures retry all valid messages and malformed messages remain failures", async () => {
  const result = await createHandler(async () => { throw new Error("S3 unavailable"); })(
    event([JSON.stringify({ NewImage: marshall({ alertInstanceId: "id" }) }), "bad json"]),
  );
  assert.deepEqual(result.batchItemFailures.map(item => item.itemIdentifier).sort(), ["message-0", "message-1"]);
});
