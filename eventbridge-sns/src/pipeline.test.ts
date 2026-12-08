import assert from "node:assert/strict";
import { test } from "node:test";
import { S3ServiceException } from "@aws-sdk/client-s3";
import type { SQSRecord } from "aws-lambda";
import { createHandler, parseMessage, type ArchiveStore } from "./archive-handler.js";
import { createTemplate, PREFIX } from "./infrastructure.js";

const record = (eventID: string, eventName = "INSERT", value = "1") => ({
  eventID, eventName,
  dynamodb: {
    ApproximateCreationDateTime: 1795528800, SequenceNumber: eventID,
    Keys: { alertInstanceId: { S: "same-item" } },
    NewImage: { alertInstanceId: { S: "same-item" }, retryCount: { N: value } },
  },
});
const message = (messageId: string, body: unknown): SQSRecord => ({
  messageId, body: JSON.stringify(body), receiptHandle: "",
  attributes: {
    ApproximateReceiveCount: "1", SentTimestamp: "0", SenderId: "",
    ApproximateFirstReceiveTimestamp: "0",
  },
  messageAttributes: {}, md5OfBody: "", eventSource: "aws:sqs",
  eventSourceARN: "arn:aws:sqs:us-east-2:123456789012:EventBridgeSnsDemo-Queue",
  awsRegion: "us-east-2",
});

function memoryStore() {
  const objects = new Map<string, { body: string; etag: string }>();
  const store: ArchiveStore = {
    async read(key) { return objects.get(key); },
    async write(key, body, etag) {
      if (objects.get(key)?.etag !== etag) {
        throw new S3ServiceException({
          name: "PreconditionFailed", $fault: "client", $metadata: { httpStatusCode: 412 },
        });
      }
      objects.set(key, { body, etag: `${Number(etag ?? 0) + 1}` });
    },
  };
  return { store, objects };
}

test("INSERT and MODIFY archive flat item images in an array", async () => {
  const { store, objects } = memoryStore();
  const handler = createHandler(store);
  const records = [
    message("m1", record("insert")),
    message("m2", record("modify", "MODIFY", "2")),
  ];
  assert.deepEqual(await handler({ Records: records }), { batchItemFailures: [] });
  assert.equal(objects.size, 1);
  const key = "events/2026-11-24/14/000001.json";
  assert.deepEqual(JSON.parse(objects.get(key)!.body), [
    { alertInstanceId: "same-item", retryCount: 1 },
    { alertInstanceId: "same-item", retryCount: 2 },
  ]);
});

test("separate and concurrent invocations accumulate records without overwriting prior versions", async () => {
  const { store, objects } = memoryStore();
  const handler = createHandler(store);
  await handler({ Records: [message("a", record("a"))] });
  const results = await Promise.all([
    handler({ Records: [message("b", record("b", "MODIFY", "2"))] }),
    handler({ Records: [message("c", record("c", "MODIFY", "3"))] }),
  ]);
  assert.deepEqual(results, [{ batchItemFailures: [] }, { batchItemFailures: [] }]);
  assert.equal(objects.size, 1);
  assert.deepEqual(JSON.parse([...objects.values()][0]!.body)
    .map((item: { retryCount: number }) => item.retryCount).sort(), [1, 2, 3]);
});

test("hourly files hold at most 5000 images", async () => {
  const { store, objects } = memoryStore();
  const handler = createHandler(store);
  const events = Array.from({ length: 5001 }, (_, index) => record(`event-${index}`));
  assert.deepEqual(await handler({ Records: [message("batch", events)] }), { batchItemFailures: [] });
  const first = "events/2026-11-24/14/000001.json";
  const second = "events/2026-11-24/14/000002.json";
  assert.equal(JSON.parse(objects.get(first)!.body).length, 5000);
  assert.equal(JSON.parse(objects.get(second)!.body).length, 1);
});

test("concurrent deliveries across a full-file boundary retain all images", async () => {
  const { store, objects } = memoryStore();
  const handler = createHandler(store);
  const first = Array.from({ length: 4999 }, (_, index) => record(`existing-${index}`));
  await handler({ Records: [message("seed", first)] });
  const results = await Promise.all([
    handler({ Records: [message("one", record("one", "INSERT", "2"))] }),
    handler({ Records: [message("other", record("other", "INSERT", "3"))] }),
  ]);
  assert.deepEqual(results, [{ batchItemFailures: [] }, { batchItemFailures: [] }]);
  const images: { retryCount: number }[] = [...objects.values()].flatMap(({ body }) => JSON.parse(body));
  assert.equal(images.length, 5001);
  assert.equal(images.filter((image) => image.retryCount === 2).length, 1);
  assert.equal(images.filter((image) => image.retryCount === 3).length, 1);
});

test("existing keyed archives are converted to arrays when appended", async () => {
  const { store, objects } = memoryStore();
  const key = "events/2026-11-24/14/000001.json";
  await store.write(key, JSON.stringify({ oldEvent: { alertInstanceId: "old" } }));
  assert.deepEqual(await createHandler(store)({ Records: [message("new", record("new"))] }),
    { batchItemFailures: [] });
  assert.deepEqual(JSON.parse(objects.get(key)!.body), [
    { alertInstanceId: "old" }, { alertInstanceId: "same-item", retryCount: 1 },
  ]);
});

test("different creation hours use separate files", async () => {
  const { store, objects } = memoryStore();
  const later = record("later");
  later.dynamodb.ApproximateCreationDateTime += 3600;
  assert.deepEqual(await createHandler(store)({ Records: [
    message("first", record("first")), message("later", later),
  ] }), { batchItemFailures: [] });
  assert.deepEqual([...objects.keys()].sort(), [
    "events/2026-11-24/14/000001.json", "events/2026-11-24/15/000001.json",
  ]);
});

test("malformed and REMOVE messages fail independently without discarding valid records", async () => {
  const { store, objects } = memoryStore();
  const handler = createHandler(store);
  const response = await handler({ Records: [
    message("good", [record("a"), record("b", "MODIFY")]),
    message("bad", {}), message("remove", record("c", "REMOVE")),
    message("empty", []),
  ] });
  assert.deepEqual(response.batchItemFailures, [
    { itemIdentifier: "bad" }, { itemIdentifier: "remove" }, { itemIdentifier: "empty" },
  ]);
  assert.equal(JSON.parse([...objects.values()][0]!.body).length, 2);
  assert.throws(() => parseMessage("not json"));
});

test("S3 failures retry every valid SQS message in the failed file", async () => {
  const handler = createHandler({
    async read() { return undefined; },
    async write() { throw new Error("S3 unavailable"); },
  });
  assert.deepEqual(await handler({ Records: [
    message("a", record("a")), message("b", record("b")),
  ] }), { batchItemFailures: [{ itemIdentifier: "a" }, { itemIdentifier: "b" }] });
});

test("empty batches do not write and large DynamoDB integers retain precision", async () => {
  const { store, objects } = memoryStore();
  const handler = createHandler(store);
  assert.deepEqual(await handler({ Records: [] }), { batchItemFailures: [] });
  assert.equal(objects.size, 0);
  await handler({ Records: [message("large", record("large", "INSERT", "9007199254740993"))] });
  assert.equal(JSON.parse([...objects.values()][0]!.body)[0].retryCount, "9007199254740993");
});

test("DynamoDB sets remain JSON arrays instead of empty objects", async () => {
  const { store, objects } = memoryStore();
  const handler = createHandler(store);
  const item = record("sets");
  await handler({ Records: [message("sets", {
    ...item, dynamodb: {
      ...item.dynamodb,
      NewImage: {
        tags: { SS: ["one", "two"] }, scores: { NS: ["1", "2"] },
      },
    },
  })] });
  assert.deepEqual(JSON.parse([...objects.values()][0]!.body)[0],
    { tags: ["one", "two"], scores: [1, 2] });
});

test("unreadable archives fail explicitly instead of overwriting existing data", async () => {
  let written = false;
  const handler = createHandler({
    async read() { return { body: "42", etag: "existing" }; },
    async write() { written = true; },
  });
  assert.deepEqual(await handler({ Records: [message("a", record("a"))] }), {
    batchItemFailures: [{ itemIdentifier: "a" }],
  });
  assert.equal(written, false);
});

test("template connects only INSERT/MODIFY through standard SNS and SQS with raw delivery", () => {
  const { Resources: resources } = createTemplate("exports.handler = async () => {};");
  assert.deepEqual(JSON.parse(resources.Pipe.Properties.SourceParameters.FilterCriteria.Filters[0]!.Pattern), {
    eventName: ["INSERT", "MODIFY"],
  });
  assert.deepEqual(resources.Pipe.Properties.Target, { Ref: "Topic" });
  assert.equal(resources.Topic.Properties.FifoTopic, false);
  assert.equal("FifoQueue" in resources.Queue.Properties, false);
  assert.equal(resources.Subscription.Properties.RawMessageDelivery, true);
  assert.deepEqual(resources.Subscription.Properties.Endpoint, { "Fn::GetAtt": ["Queue", "Arn"] });
  assert.ok(resources.Mapping.Properties.BatchSize > 1);
  assert.ok(resources.Mapping.Properties.MaximumBatchingWindowInSeconds > 0);
  assert.ok(resources.Queue.Properties.VisibilityTimeout >=
    resources.Writer.Properties.Timeout * 6 + resources.Mapping.Properties.MaximumBatchingWindowInSeconds);
  assert.equal(resources.Table.Properties.TableName, `${PREFIX}-AlertsTable`);
  assert.deepEqual(resources.Table.Properties.KeySchema, [
    { AttributeName: "alertInstanceId", KeyType: "HASH" },
  ]);
  assert.deepEqual(resources.Table.Properties.AttributeDefinitions, [
    { AttributeName: "alertInstanceId", AttributeType: "S" },
  ]);
});
