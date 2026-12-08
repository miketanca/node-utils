import assert from "node:assert/strict";
import { test, type TestContext } from "node:test";
import {
  DynamoDBClient, DescribeTableCommand, DescribeContinuousBackupsCommand,
  UpdateContinuousBackupsCommand, GetResourcePolicyCommand as GetTablePolicy,
  PutResourcePolicyCommand as PutTablePolicy, PolicyNotFoundException,
} from "@aws-sdk/client-dynamodb";
import {
  RedshiftClient, DescribeClustersCommand, DescribeClusterParametersCommand,
  DescribeIntegrationsCommand, CreateIntegrationCommand,
  GetResourcePolicyCommand as GetWarehousePolicy, PutResourcePolicyCommand as PutWarehousePolicy,
} from "@aws-sdk/client-redshift";
import {
  RedshiftDataClient, ExecuteStatementCommand, DescribeStatementCommand, GetStatementResultCommand,
} from "@aws-sdk/client-redshift-data";
import { RedshiftServerlessClient, GetWorkgroupCommand, GetNamespaceCommand } from "@aws-sdk/client-redshift-serverless";
import { STSClient } from "@aws-sdk/client-sts";
import { KMSClient } from "@aws-sdk/client-kms";
import { deployRedshiftPipeline, mergeResourcePolicy, readRedshiftConfig } from "./redshift-pipeline.js";

const region = "us-east-2";
const account = "123456789012";
const id = "11111111-1111-1111-1111-111111111111";
const targetArn = `arn:aws:redshift-serverless:${region}:${account}:namespace/${id}`;
const sourceArn = `arn:aws:dynamodb:${region}:${account}:table/test`;
const integrationArn = `arn:aws:redshift:${region}:${account}:integration:${id}`;
const env = {
  AWS_REGION: region, DYNAMODB_TABLE_NAME: "test", REDSHIFT_TARGET_ARN: targetArn,
  REDSHIFT_WORKGROUP_NAME: "analytics", REDSHIFT_DATABASE: "dynamodb_replica",
};
const config = readRedshiftConfig(env);

function fixture(t: TestContext) {
  const aws = {
    dynamo: new DynamoDBClient({ region }),
    redshift: new RedshiftClient({ region }),
    data: new RedshiftDataClient({ region }),
    serverless: new RedshiftServerlessClient({ region }),
    sts: new STSClient({ region }),
    kms: new KMSClient({ region }),
    sleep: async () => {},
  };
  const state = {
    created: false, attached: false, databaseExists: false, pitr: false,
    tablePolicy: JSON.stringify({ Version: "2012-10-17", Statement: {
      Sid: "UnrelatedAccess", Effect: "Allow", Action: "dynamodb:GetItem", Resource: sourceArn,
    } }),
    warehousePolicy: undefined as string | undefined,
    integrationStatus: "active", tableStatus: "Synced", sqlError: "",
    namespaceArn: targetArn, sourceKeyManager: "CUSTOMER", kmsSource: false,
  };
  const calls: unknown[] = [];
  t.mock.method(aws.sts, "send", async () => ({ Account: account }));
  t.mock.method(aws.kms, "send", async () => ({ KeyMetadata: { KeyManager: state.sourceKeyManager } }));
  t.mock.method(aws.dynamo, "send", async (command: unknown) => {
    calls.push(command);
    if (command instanceof DescribeTableCommand) return { Table: {
      TableArn: sourceArn, TableStatus: "ACTIVE",
      ...(state.kmsSource ? { SSEDescription: { SSEType: "KMS", KMSMasterKeyArn: "key" } } : {}),
    } };
    if (command instanceof DescribeContinuousBackupsCommand) return { ContinuousBackupsDescription: {
      PointInTimeRecoveryDescription: { PointInTimeRecoveryStatus: state.pitr ? "ENABLED" : "DISABLED" },
    } };
    if (command instanceof UpdateContinuousBackupsCommand) { state.pitr = true; return {}; }
    if (command instanceof GetTablePolicy) return { Policy: state.tablePolicy, RevisionId: "revision-1" };
    if (command instanceof PutTablePolicy) { state.tablePolicy = command.input.Policy!; return {}; }
    throw new Error("Unexpected DynamoDB command");
  });
  t.mock.method(aws.serverless, "send", async (command: unknown) => {
    if (command instanceof GetWorkgroupCommand) return { workgroup: {
      namespaceName: "analytics", status: "AVAILABLE", configParameters: [
        { parameterKey: "enable_case_sensitive_identifier", parameterValue: "true" },
      ],
    } };
    if (command instanceof GetNamespaceCommand) return { namespace: { namespaceArn: state.namespaceArn } };
    throw new Error("Unexpected Serverless command");
  });
  t.mock.method(aws.redshift, "send", async (command: unknown) => {
    calls.push(command);
    if (command instanceof DescribeClustersCommand) return { Clusters: [{
      ClusterNamespaceArn: state.namespaceArn, ClusterStatus: "available",
      ClusterParameterGroups: [{ ParameterGroupName: "zero-etl", ParameterApplyStatus: "in-sync" }],
    }] };
    if (command instanceof DescribeClusterParametersCommand) return { Parameters: [
      { ParameterName: "enable_case_sensitive_identifier", ParameterValue: "true" },
    ] };
    if (command instanceof GetWarehousePolicy) return {
      ResourcePolicy: state.warehousePolicy ? { Policy: state.warehousePolicy } : undefined,
    };
    if (command instanceof PutWarehousePolicy) { state.warehousePolicy = command.input.Policy!; return {}; }
    if (command instanceof CreateIntegrationCommand) { state.created = true; return { IntegrationArn: integrationArn }; }
    if (command instanceof DescribeIntegrationsCommand) {
      if (!command.input.IntegrationArn && !command.input.Marker) return { Integrations: [], Marker: "page-2" };
      return { Integrations: state.created ? [{
        IntegrationName: config.integrationName, SourceArn: sourceArn, TargetArn: state.namespaceArn,
        IntegrationArn: integrationArn, Status: state.integrationStatus, Errors: [{ ErrorMessage: "source unavailable" }],
      }] : [] };
    }
    throw new Error("Unexpected Redshift command");
  });
  const statements = new Map<string, string>();
  t.mock.method(aws.data, "send", async (command: unknown) => {
    calls.push(command);
    if (command instanceof ExecuteStatementCommand) {
      const statementId = `statement-${statements.size}`;
      statements.set(statementId, command.input.Sql!);
      if (command.input.Sql?.startsWith("CREATE DATABASE")) state.attached = true;
      return { Id: statementId };
    }
    if (command instanceof DescribeStatementCommand) return {
      Status: state.sqlError ? "FAILED" : "FINISHED", Error: state.sqlError,
      HasResultSet: !statements.get(command.input.Id!)?.startsWith("CREATE DATABASE"),
    };
    if (command instanceof GetStatementResultCommand) {
      const sql = statements.get(command.input.Id!)!;
      if (sql.startsWith("SHOW")) return { Records: [[{ stringValue: "on" }]] };
      if (sql.includes("pg_user")) return { Records: [[{ stringValue: "true" }]] };
      if (sql.includes("svv_integration_table_state")) return { Records: [[
        { stringValue: state.tableStatus }, { stringValue: "source unavailable" },
      ]] };
      if (sql.includes("svv_integration")) return { Records: state.attached ? [[
        { stringValue: id }, { stringValue: config.database },
      ]] : [] };
      if (sql.includes("pg_database")) return { Records: state.databaseExists ? [[{ stringValue: config.database }]] : [] };
    }
    throw new Error("Unexpected Data API command");
  });
  return { aws, state, calls };
}

test("configuration rejects ambiguous destinations and unsafe database names before AWS calls", () => {
  assert.throws(() => readRedshiftConfig({}), /AWS_REGION/);
  assert.throws(() => readRedshiftConfig({ ...env, REDSHIFT_CLUSTER_IDENTIFIER: "cluster" }), /exactly one/);
  assert.throws(() => readRedshiftConfig({ ...env, AWS_REGION: "us-west-2" }), /namespace ARN/);
  assert.throws(() => readRedshiftConfig({ ...env, REDSHIFT_DATABASE: "db'; DROP DATABASE dev" }), /SQL identifier/);
  assert.throws(() => readRedshiftConfig({ ...env, REDSHIFT_MAX_WAIT_SECONDS: "NaN" }), /positive integer/);
});

test("policy updates preserve single-statement policies and remain idempotent", () => {
  const original = JSON.stringify({ Version: "2012-10-17", Id: "keep", Statement: { Sid: "Other", Effect: "Deny" } });
  const additions = [{ Sid: "Managed", Effect: "Allow" }];
  const merged = mergeResourcePolicy(original, additions);
  assert.deepEqual(JSON.parse(merged), {
    Version: "2012-10-17", Id: "keep", Statement: [{ Sid: "Other", Effect: "Deny" }, ...additions],
  });
  assert.equal(mergeResourcePolicy(merged, additions), merged);
  assert.throws(() => mergeResourcePolicy('{"Statement":[null]}', additions), /Invalid existing/);
});

test("deploy enables PITR, preserves policies, creates and attaches integration, then verifies replication", async (t) => {
  const { aws, state, calls } = fixture(t);
  assert.deepEqual(await deployRedshiftPipeline(config, aws), {
    integrationArn, database: config.database,
  });
  assert.equal(state.pitr, true);
  const tableWrite = calls.find((c) => c instanceof PutTablePolicy);
  assert.ok(tableWrite instanceof PutTablePolicy);
  assert.equal(tableWrite.input.ExpectedRevisionId, "revision-1");
  const policy = JSON.parse(tableWrite.input.Policy!);
  assert.equal(policy.Statement[0].Sid, "UnrelatedAccess");
  assert.deepEqual(policy.Statement[1].Action, ["dynamodb:DescribeTable", "dynamodb:ExportTableToPointInTime"]);
  assert.equal(policy.Statement[1].Resource, sourceArn);
  assert.equal(policy.Statement[1].Condition.StringEquals["aws:SourceAccount"], account);
  assert.equal(policy.Statement[2].Resource, `${sourceArn}/export/*`);
  assert.ok(calls.some((c) => c instanceof DescribeIntegrationsCommand && c.input.Marker === "page-2"));
  assert.ok(calls.some((c) => c instanceof ExecuteStatementCommand &&
    c.input.Sql === `CREATE DATABASE "${config.database}" FROM INTEGRATION '${id}'`));
  const createCount = calls.filter((c) => c instanceof CreateIntegrationCommand).length;
  const sqlCreates = calls.filter((c) => c instanceof ExecuteStatementCommand && c.input.Sql?.startsWith("CREATE DATABASE")).length;
  await deployRedshiftPipeline(config, aws);
  assert.equal(calls.filter((c) => c instanceof CreateIntegrationCommand).length, createCount);
  assert.equal(calls.filter((c) => c instanceof ExecuteStatementCommand && c.input.Sql?.startsWith("CREATE DATABASE")).length, sqlCreates);
  assert.equal(calls.filter((c) => c instanceof PutTablePolicy).length, 1);
  assert.equal(calls.filter((c) => c instanceof PutWarehousePolicy).length, 1);
});

test("provisioned cluster uses namespace ARN for both integration target and resource policy", async (t) => {
  const { aws, state, calls } = fixture(t);
  const clusterArn = `arn:aws:redshift:${region}:${account}:namespace:${id}`;
  state.namespaceArn = clusterArn;
  await deployRedshiftPipeline(readRedshiftConfig({
    ...env, REDSHIFT_TARGET_ARN: clusterArn, REDSHIFT_WORKGROUP_NAME: "",
    REDSHIFT_CLUSTER_IDENTIFIER: "analytics", REDSHIFT_DB_USER: "admin",
  }), aws);
  const create = calls.find((c) => c instanceof CreateIntegrationCommand);
  assert.ok(create instanceof CreateIntegrationCommand);
  assert.equal(create.input.TargetArn, clusterArn);
  const policy = calls.find((c) => c instanceof PutWarehousePolicy);
  assert.ok(policy instanceof PutWarehousePolicy);
  assert.equal(policy.input.ResourceArn, clusterArn);
});

test("a mismatched workgroup fails before changing resources", async (t) => {
  const { aws, state, calls } = fixture(t);
  state.namespaceArn = `${targetArn}-different`;
  await assert.rejects(deployRedshiftPipeline(config, aws), /Workgroup does not match/);
  assert.equal(calls.filter((c) => c instanceof UpdateContinuousBackupsCommand || c instanceof PutTablePolicy).length, 0);
});

test("AWS-managed source encryption is rejected before provisioning", async (t) => {
  const { aws, state, calls } = fixture(t);
  state.kmsSource = true;
  state.sourceKeyManager = "AWS";
  await assert.rejects(deployRedshiftPipeline(config, aws), /AWS-managed source KMS keys/);
  assert.ok(!calls.some((c) => c instanceof CreateIntegrationCommand));
});

test("existing unrelated database is never adopted or replaced", async (t) => {
  const { aws, state, calls } = fixture(t);
  state.databaseExists = true;
  await assert.rejects(deployRedshiftPipeline(config, aws), /already exists without this integration/);
  assert.ok(!calls.some((c) => c instanceof ExecuteStatementCommand && c.input.Sql?.startsWith("CREATE DATABASE")));
});

test("integration and table failures are surfaced instead of reporting success", async (t) => {
  const { aws, state } = fixture(t);
  state.integrationStatus = "failed";
  await assert.rejects(deployRedshiftPipeline(config, aws), /Integration failed.*source unavailable/);
  state.integrationStatus = "active";
  state.tableStatus = "Failed";
  await assert.rejects(deployRedshiftPipeline(config, aws), /Table replication Failed: source unavailable/);
});

test("SQL errors stop deployment before modifying AWS resources", async (t) => {
  const { aws, state, calls } = fixture(t);
  state.sqlError = "permission denied";
  await assert.rejects(deployRedshiftPipeline(config, aws), /FAILED: permission denied/);
  assert.ok(!calls.some((c) => c instanceof UpdateContinuousBackupsCommand));
});

test("a missing DynamoDB policy is created with a NO_POLICY revision precondition", async (t) => {
  const { aws, calls } = fixture(t);
  const send = aws.dynamo.send.bind(aws.dynamo);
  t.mock.method(aws.dynamo, "send", async (command: Parameters<typeof aws.dynamo.send>[0]) => {
    if (command instanceof GetTablePolicy) {
      throw new PolicyNotFoundException({ message: "No policy", $metadata: {} });
    }
    return send(command);
  });
  await deployRedshiftPipeline(config, aws);
  const write = calls.find((c) => c instanceof PutTablePolicy);
  assert.ok(write instanceof PutTablePolicy);
  assert.equal(write.input.ExpectedRevisionId, "NO_POLICY");
});

test("an integration that never becomes active times out and leaves resources intact", async (t) => {
  const { aws, state, calls } = fixture(t);
  state.integrationStatus = "creating";
  t.mock.timers.enable({ apis: ["Date"], now: 0 });
  t.mock.method(aws, "sleep", async (ms: number) => { t.mock.timers.tick(ms); });
  await assert.rejects(
    deployRedshiftPipeline({ ...config, maxWaitSeconds: 1 }, aws),
    /Timed out waiting for active integration.*Resources are retained/,
  );
  assert.equal(state.created, true);
  assert.equal(state.attached, false);
  assert.ok(!calls.some((c) => c instanceof ExecuteStatementCommand && c.input.Sql?.startsWith("CREATE DATABASE")));
});
