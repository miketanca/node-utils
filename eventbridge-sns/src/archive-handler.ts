import {
  GetObjectCommand, PutObjectCommand, S3Client, S3ServiceException,
} from "@aws-sdk/client-s3";
import type { AttributeValue } from "@aws-sdk/client-dynamodb";
import { unmarshall } from "@aws-sdk/util-dynamodb";
import type { SQSEvent, SQSBatchResponse } from "aws-lambda";

export interface ArchiveRecord {
  eventID: string;
  approximateCreationDateTime: number;
  newImage: Record<string, unknown>;
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

export function parseMessage(body: string): ArchiveRecord[] {
  const parsed: unknown = JSON.parse(body);
  const records: unknown[] = Array.isArray(parsed) ? parsed : [parsed];
  if (records.length === 0) throw new Error("Empty stream batch");
  return records.map((record) => {
    if (!isObject(record) || !isObject(record.dynamodb)) {
      throw new Error("Expected a raw DynamoDB stream record");
    }
    const data = record.dynamodb;
    if (
      typeof record.eventID !== "string" || !record.eventID ||
      (record.eventName !== "INSERT" && record.eventName !== "MODIFY") ||
      typeof data.ApproximateCreationDateTime !== "number" ||
      !Number.isFinite(data.ApproximateCreationDateTime) ||
      !isObject(data.NewImage)
    ) {
      throw new Error("Invalid INSERT/MODIFY stream record");
    }
    // The SDK validates the DynamoDB attribute-value representation.
    const decode = (value: Record<string, unknown>) =>
      unmarshall(value as Record<string, AttributeValue>);
    return {
      eventID: record.eventID,
      approximateCreationDateTime: data.ApproximateCreationDateTime,
      newImage: decode(data.NewImage),
    };
  });
}

export interface ArchiveStore {
  read(key: string): Promise<{ body: string; etag: string } | undefined>;
  write(key: string, body: string, etag?: string): Promise<void>;
}

function objectKey(record: ArchiveRecord): string {
  const iso = new Date(record.approximateCreationDateTime * 1000).toISOString();
  return `events/${iso.slice(0, 10)}/${iso.slice(11, 13)}`;
}

const MAX_RECORDS_PER_FILE = 5000;

async function appendRecords(store: ArchiveStore, prefix: string, records: ArchiveRecord[]) {
  const pending = new Map(records.map((record) => [record.eventID, record.newImage]));
  let conflicts = 0;
  while (pending.size > 0) {
    let retry = false;
    for (let part = 1; pending.size > 0; part++) {
      const key = `${prefix}/${String(part).padStart(6, "0")}.json`;
      const existing = await store.read(key);
      const previous: unknown = existing ? JSON.parse(existing.body) : {};
      if (!isObject(previous) || !Object.values(previous).every(isObject) ||
        Object.keys(previous).length > MAX_RECORDS_PER_FILE) {
        throw new Error(`Invalid archive JSON object at ${key}`);
      }
      for (const id of Object.keys(previous)) pending.delete(id);
      const capacity = MAX_RECORDS_PER_FILE - Object.keys(previous).length;
      if (pending.size === 0) return;
      if (capacity === 0) continue;
      const additions = [...pending.entries()].slice(0, capacity);
      const body = JSON.stringify({ ...previous, ...Object.fromEntries(additions) }, (_key, value: unknown) => {
        if (typeof value === "bigint") return value.toString();
        return value instanceof Set ? [...value] : value;
      });
      try {
        await store.write(key, body, existing?.etag);
        for (const [id] of additions) pending.delete(id);
        conflicts = 0;
      } catch (error) {
        const conflict = error instanceof S3ServiceException &&
          [409, 412].includes(error.$metadata.httpStatusCode ?? 0);
        if (!conflict || ++conflicts >= 8) throw error;
        await new Promise((resolve) =>
          setTimeout(resolve, Math.random() * Math.min(1000, 25 * 2 ** (conflicts - 1))));
        retry = true;
        break;
      }
    }
    if (!retry && pending.size > 0) throw new Error(`Unable to append records to ${prefix}`);
  }
}

export function createHandler(store: ArchiveStore) {
  return async (event: SQSEvent): Promise<SQSBatchResponse> => {
    const failures = new Set<string>();
    const groups = new Map<string, { records: ArchiveRecord[]; messageIds: Set<string> }>();
    for (const message of event.Records) {
      try {
        const parsed = parseMessage(message.body);
        const keyed = parsed.map((record) => ({ record, key: objectKey(record) }));
        for (const { record, key } of keyed) {
          const group = groups.get(key) ?? { records: [], messageIds: new Set<string>() };
          group.records.push(record);
          group.messageIds.add(message.messageId);
          groups.set(key, group);
        }
      } catch (error) {
        console.error(`Invalid SQS message ${message.messageId}`, error);
        failures.add(message.messageId);
      }
    }
    for (const [key, group] of groups) {
      try {
        await appendRecords(store, key, group.records);
        console.log(`Archived ${group.records.length} records to ${key}`);
      } catch (error) {
        console.error(`Failed to write ${key}`, error);
        for (const messageId of group.messageIds) failures.add(messageId);
      }
    }
    return { batchItemFailures: [...failures].map((itemIdentifier) => ({ itemIdentifier })) };
  };
}

const s3 = new S3Client({});
function bucket() {
  if (!process.env.BUCKET_NAME) throw new Error("BUCKET_NAME is required");
  return process.env.BUCKET_NAME;
}
export const handler = createHandler({
  async read(key) {
    try {
      const result = await s3.send(new GetObjectCommand({ Bucket: bucket(), Key: key }));
      if (!result.Body || !result.ETag) throw new Error(`Incomplete S3 object at ${key}`);
      return { body: await result.Body.transformToString(), etag: result.ETag };
    } catch (error) {
      if (error instanceof S3ServiceException && error.name === "NoSuchKey") return undefined;
      throw error;
    }
  },
  async write(key, body, etag) {
    await s3.send(new PutObjectCommand({
      Bucket: bucket(), Key: key, Body: body, ContentType: "application/json",
      ...(etag ? { IfMatch: etag } : { IfNoneMatch: "*" }),
    }));
  },
});
