import assert from "node:assert/strict";
import { test } from "node:test";
import { createTemplate } from "./template.js";

interface TestResource {
  Type: string;
  Properties: {
    SSESpecification: { SSEType: string };
    KmsMasterKeyId: unknown;
    BucketEncryption: { ServerSideEncryptionConfiguration: { ServerSideEncryptionByDefault: { SSEAlgorithm: string } }[] };
    SourceParameters: { FilterCriteria: { Filters: { Pattern: string }[] } };
    TargetParameters: { InputTemplate: string };
    RawMessageDelivery: boolean;
    PolicyDocument: { Statement: {
      Action: string | string[];
      Resource: unknown;
      Condition: { ArnEquals: { "aws:SourceArn": { "Fn::Sub": string } } };
    }[] };
  };
}

function resources(): Record<string, TestResource> {
  return JSON.parse(JSON.stringify(createTemplate("exports.handler=()=>{};", "arn:aws:iam::123456789012:user/deployer").Resources));
}

test("uses CMKs for all four stores and only passes NewImage for INSERT/MODIFY", () => {
  const r = resources();
  assert.equal(r.Table.Properties.SSESpecification.SSEType, "KMS");
  for (const name of ["Topic", "Queue"]) assert.ok(r[name].Properties.KmsMasterKeyId);
  assert.equal(r.Archive.Properties.BucketEncryption.ServerSideEncryptionConfiguration[0].ServerSideEncryptionByDefault.SSEAlgorithm, "aws:kms");
  const pipe = r.Pipe.Properties;
  assert.deepEqual(JSON.parse(pipe.SourceParameters.FilterCriteria.Filters[0].Pattern), { eventName: ["INSERT", "MODIFY"] });
  assert.equal(pipe.TargetParameters.InputTemplate, '{"NewImage": <$.dynamodb.NewImage>}');
  assert.equal(r.Subscription.Properties.RawMessageDelivery, true);
  assert.equal(Object.values(r).filter(item => item.Type === "AWS::KMS::Key").length, 4);
});

test("runtime roles have no wildcard actions/resources or cross-pipeline access", () => {
  const r = resources();
  for (const name of ["TableRolePolicy", "PipeRolePolicy", "WriterRolePolicy"]) {
    for (const statement of r[name].Properties.PolicyDocument.Statement) {
      assert.notEqual(statement.Resource, "*");
      for (const action of [statement.Action].flat()) assert.ok(!action.includes("*"));
      const resource = JSON.stringify(statement.Resource);
      assert.ok(resource.includes("EventBridgeSnsDemo") || resource.includes("eventbridgesnsdemo") ||
        ["Table", "TableKey", "TopicKey", "QueueKey", "ArchiveKey"].some(name => resource.includes(`"${name}"`)));
    }
  }
  const writer = r.WriterRolePolicy.Properties.PolicyDocument.Statement;
  assert.ok(!writer.some(s => [s.Action].flat().some(a => a.startsWith("dynamodb:") || a === "s3:GetObject" || a === "s3:ListBucket")));
  assert.equal(r.QueuePolicy.Properties.PolicyDocument.Statement[0].Condition.ArnEquals["aws:SourceArn"]["Fn::Sub"].endsWith("EventBridgeSnsDemo-Topic"), true);
  const sourceDecrypt = r.PipeRolePolicy.Properties.PolicyDocument.Statement.find(s =>
    s.Action === "kms:Decrypt" && JSON.stringify(s.Resource) === JSON.stringify({ "Fn::GetAtt": ["TableKey", "Arn"] }));
  assert.ok(sourceDecrypt, "Pipes must validate the source CMK directly before polling");
});
