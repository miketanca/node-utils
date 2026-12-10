import { createHash } from "node:crypto";
import { PutObjectCommand, S3Client } from "@aws-sdk/client-s3";
import { unmarshall } from "@aws-sdk/util-dynamodb";
import type { AttributeValue } from "@aws-sdk/client-dynamodb";
import type { SQSEvent, SQSBatchResponse } from "aws-lambda";

function jsonValue(value: unknown): unknown {
  if (typeof value === "bigint") return value.toString();
  if (value instanceof Set) return [...value].map(jsonValue);
  if (value instanceof Uint8Array) return Buffer.from(value).toString("base64");
  if (Array.isArray(value)) return value.map(jsonValue);
  if (value !== null && typeof value === "object") {
    return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, jsonValue(item)]));
  }
  return value;
}

function isAttribute(value: unknown): value is AttributeValue {
  if (value === null || typeof value !== "object" || Array.isArray(value)) return false;
  const entries = Object.entries(value);
  if (entries.length !== 1) return false;
  const [tag, data] = entries[0];
  switch (tag) {
    case "S": return typeof data === "string";
    case "N": return typeof data === "string" && /^-?\d+(\.\d+)?([eE][+-]?\d+)?$/.test(data);
    case "BOOL": return typeof data === "boolean";
    case "NULL": return data === true;
    case "B": return typeof data === "string";
    case "SS": case "BS": return Array.isArray(data) && data.length > 0 && data.every(item => typeof item === "string");
    case "NS": return Array.isArray(data) && data.length > 0 && data.every(item => isAttribute({ N: item }));
    case "L": return Array.isArray(data) && data.every(isAttribute);
    case "M": return data !== null && typeof data === "object" && !Array.isArray(data) && Object.values(data).every(isAttribute);
    default: return false;
  }
}

export function decodeImage(body: string): Record<string, unknown> {
  const message: unknown = JSON.parse(body);
  if (message === null || typeof message !== "object" || Array.isArray(message) ||
      Object.keys(message).length !== 1 || !("NewImage" in message)) {
    throw new Error("Expected a single NewImage transport field");
  }
  const image: unknown = message.NewImage;
  if (image === null || typeof image !== "object" || Array.isArray(image)) {
    throw new Error("Expected a DynamoDB NewImage object");
  }
  const attributes: Record<string, AttributeValue> = {};
  for (const [key, value] of Object.entries(image)) {
    if (!isAttribute(value)) throw new Error(`Invalid DynamoDB attribute: ${key}`);
    attributes[key] = value;
  }
  if (!attributes.alertInstanceId || !("S" in attributes.alertInstanceId) || !attributes.alertInstanceId.S) {
    throw new Error("NewImage must contain a nonempty string alertInstanceId");
  }
  return Object.fromEntries(
    Object.entries(unmarshall(attributes)).map(([key, value]) => [key, jsonValue(value)]),
  );
}

type WriteBatch = (key: string, body: string) => Promise<void>;

export function createHandler(write: WriteBatch, now = () => new Date()) {
  return async (event: SQSEvent): Promise<SQSBatchResponse> => {
    const failures: SQSBatchResponse["batchItemFailures"] = [];
    const valid: { id: string; image: Record<string, unknown> }[] = [];
    for (const record of event.Records) {
      try {
        valid.push({ id: record.messageId, image: decodeImage(record.body) });
      } catch (error) {
        console.error("Invalid pipeline message", record.messageId, error);
        failures.push({ itemIdentifier: record.messageId });
      }
    }
    if (valid.length) {
      valid.sort((a, b) => a.id.localeCompare(b.id));
      const hash = createHash("sha256").update(JSON.stringify(valid.map(item => item.id))).digest("hex");
      const key = `events/${now().toISOString().slice(0, 10)}/${hash}.json`;
      try {
        await write(key, JSON.stringify(valid.map(item => item.image)));
      } catch (error) {
        console.error("S3 archive write failed", error);
        failures.push(...valid.map(item => ({ itemIdentifier: item.id })));
      }
    }
    return { batchItemFailures: failures };
  };
}

const s3 = new S3Client({});
export const handler = createHandler(async (Key, Body) => {
  const Bucket = process.env.ARCHIVE_BUCKET;
  const SSEKMSKeyId = process.env.ARCHIVE_KEY_ARN;
  if (!Bucket || !SSEKMSKeyId) throw new Error("Missing archive bucket or CMK configuration");
  await s3.send(new PutObjectCommand({
    Bucket, Key, Body, ContentType: "application/json",
    ServerSideEncryption: "aws:kms", SSEKMSKeyId,
  }));
});
