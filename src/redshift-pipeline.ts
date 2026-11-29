import {
  DynamoDBClient, DescribeTableCommand, DescribeContinuousBackupsCommand,
  UpdateContinuousBackupsCommand, GetResourcePolicyCommand as GetTablePolicy,
  PutResourcePolicyCommand as PutTablePolicy, PolicyNotFoundException,
} from "@aws-sdk/client-dynamodb";
import {
  RedshiftClient, DescribeClustersCommand, DescribeClusterParametersCommand, DescribeIntegrationsCommand,
  CreateIntegrationCommand, GetResourcePolicyCommand as GetWarehousePolicy,
  PutResourcePolicyCommand as PutWarehousePolicy, ResourceNotFoundFault,
  type Integration,
} from "@aws-sdk/client-redshift";
import {
  RedshiftDataClient, ExecuteStatementCommand, DescribeStatementCommand,
  GetStatementResultCommand, CancelStatementCommand,
  type ExecuteStatementCommandInput, type Field,
} from "@aws-sdk/client-redshift-data";
import {
  RedshiftServerlessClient, GetWorkgroupCommand, GetNamespaceCommand,
} from "@aws-sdk/client-redshift-serverless";
import { STSClient, GetCallerIdentityCommand } from "@aws-sdk/client-sts";
import { KMSClient, DescribeKeyCommand } from "@aws-sdk/client-kms";
import { createHash } from "node:crypto";

export interface RedshiftConfig {
  region: string;
  tableName: string;
  targetArn: string;
  integrationName: string;
  database: string;
  adminDatabase: string;
  workgroupName?: string;
  clusterIdentifier?: string;
  secretArn?: string;
  dbUser?: string;
  maxWaitSeconds: number;
}

export function readRedshiftConfig(env: NodeJS.ProcessEnv = process.env): RedshiftConfig {
  const required = (name: string) => {
    const value = env[name]?.trim();
    if (!value) throw new Error(`${name} is required`);
    return value;
  };
  const region = required("AWS_REGION");
  const targetArn = required("REDSHIFT_TARGET_ARN");
  const match = /^arn:(aws[a-z-]*):(redshift|redshift-serverless):([^:]+):(\d{12}):namespace[:/]([0-9a-f-]+)$/.exec(targetArn);
  if (!match || match[3] !== region) {
    throw new Error("REDSHIFT_TARGET_ARN must be a Redshift namespace ARN in AWS_REGION");
  }
  const workgroupName = env.REDSHIFT_WORKGROUP_NAME?.trim() || undefined;
  const clusterIdentifier = env.REDSHIFT_CLUSTER_IDENTIFIER?.trim() || undefined;
  if (Boolean(workgroupName) === Boolean(clusterIdentifier) ||
      (match[2] === "redshift-serverless") !== Boolean(workgroupName)) {
    throw new Error("Set exactly one matching REDSHIFT_WORKGROUP_NAME or REDSHIFT_CLUSTER_IDENTIFIER");
  }
  const database = required("REDSHIFT_DATABASE");
  if (!/^[a-z][a-z0-9_]{0,126}$/.test(database)) {
    throw new Error("REDSHIFT_DATABASE must be a lowercase SQL identifier (maximum 127 characters)");
  }
  const integrationName = env.REDSHIFT_INTEGRATION_NAME?.trim() || "dynamodb-redshift";
  if (!/^[a-zA-Z][a-zA-Z0-9-]{0,62}$/.test(integrationName)) {
    throw new Error("REDSHIFT_INTEGRATION_NAME must start with a letter and contain at most 63 letters, digits or hyphens");
  }
  const maxWaitSeconds = Number(env.REDSHIFT_MAX_WAIT_SECONDS ?? "7200");
  if (!Number.isSafeInteger(maxWaitSeconds) || maxWaitSeconds <= 0) {
    throw new Error("REDSHIFT_MAX_WAIT_SECONDS must be a positive integer");
  }
  const secretArn = env.REDSHIFT_SECRET_ARN?.trim() || undefined;
  const dbUser = env.REDSHIFT_DB_USER?.trim() || undefined;
  if (secretArn && dbUser) throw new Error("Use REDSHIFT_SECRET_ARN or REDSHIFT_DB_USER, not both");
  if (workgroupName && dbUser) throw new Error("Serverless IAM authentication does not use REDSHIFT_DB_USER");
  if (clusterIdentifier && !secretArn && !dbUser) {
    throw new Error("Provisioned clusters require REDSHIFT_SECRET_ARN or REDSHIFT_DB_USER");
  }
  return {
    region, targetArn, database, integrationName, maxWaitSeconds,
    tableName: required("DYNAMODB_TABLE_NAME"),
    adminDatabase: env.REDSHIFT_ADMIN_DATABASE?.trim() || "dev",
    workgroupName, clusterIdentifier, secretArn, dbUser,
  };
}

const isObject = (value: unknown): value is Record<string, unknown> =>
  typeof value === "object" && value !== null && !Array.isArray(value);

export function mergeResourcePolicy(
  policy: string | undefined, additions: Record<string, unknown>[],
): string {
  const parsed: unknown = policy === undefined
    ? { Version: "2012-10-17", Statement: [] }
    : JSON.parse(policy);
  if (!isObject(parsed) || !("Statement" in parsed)) throw new Error("Invalid existing resource policy");
  const statements: unknown[] = Array.isArray(parsed.Statement)
    ? parsed.Statement : [parsed.Statement];
  if (!statements.every(isObject)) throw new Error("Invalid existing resource policy statements");
  const managedSids = new Set(additions.map((statement) => statement.Sid));
  return JSON.stringify({
    ...parsed,
    Statement: [...statements.filter((statement) => !managedSids.has(statement.Sid)), ...additions],
  });
}

function clients(region: string) {
  return {
    dynamo: new DynamoDBClient({ region }),
    redshift: new RedshiftClient({ region }),
    data: new RedshiftDataClient({ region }),
    serverless: new RedshiftServerlessClient({ region }),
    sts: new STSClient({ region }),
    kms: new KMSClient({ region }),
    sleep: (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms)),
  };
}

type Clients = ReturnType<typeof clients>;

function text(field: Field | undefined): string {
  if (field?.isNull) return "";
  if (field?.stringValue === undefined) throw new Error("Unexpected Redshift query result");
  return field.stringValue.trim();
}

export async function deployRedshiftPipeline(config: RedshiftConfig, aws: Clients = clients(config.region)) {
  const connection: Omit<ExecuteStatementCommandInput, "Sql"> = {
    Database: config.adminDatabase,
    WorkgroupName: config.workgroupName,
    ClusterIdentifier: config.clusterIdentifier,
    SecretArn: config.secretArn,
    DbUser: config.dbUser,
  };
  async function query(sql: string, parameters?: ExecuteStatementCommandInput["Parameters"]) {
    const { Id } = await aws.data.send(new ExecuteStatementCommand({
      ...connection, Sql: sql, Parameters: parameters,
    }));
    if (!Id) throw new Error("Redshift Data API did not return a statement ID");
    const deadline = Date.now() + 120_000;
    while (Date.now() < deadline) {
      const result = await aws.data.send(new DescribeStatementCommand({ Id }));
      if (result.Status === "FAILED" || result.Status === "ABORTED") {
        throw new Error(`Redshift statement ${Id} ${result.Status}: ${result.Error ?? "no error details"}`);
      }
      if (result.Status === "FINISHED") {
        if (!result.HasResultSet) return [];
        const rows: Field[][] = [];
        let NextToken: string | undefined;
        do {
          const page = await aws.data.send(new GetStatementResultCommand({ Id, NextToken }));
          if (!page.Records) throw new Error(`Missing result records for statement ${Id}`);
          rows.push(...page.Records);
          NextToken = page.NextToken;
        } while (NextToken);
        return rows;
      }
      await aws.sleep(1000);
    }
    await aws.data.send(new CancelStatementCommand({ Id }));
    throw new Error(`Timed out waiting for Redshift statement ${Id}; cancellation requested`);
  }
  async function waitFor(label: string, check: () => Promise<boolean>) {
    const deadline = Date.now() + config.maxWaitSeconds * 1000;
    do {
      if (await check()) return;
      await aws.sleep(10_000);
    } while (Date.now() < deadline);
    throw new Error(`Timed out waiting for ${label}. Resources are retained; inspect AWS status and rerun.`);
  }

  const { Account } = await aws.sts.send(new GetCallerIdentityCommand({}));
  const { Table } = await aws.dynamo.send(new DescribeTableCommand({ TableName: config.tableName }));
  if (!Table?.TableArn || Table.TableStatus !== "ACTIVE") throw new Error("Source table must exist and be ACTIVE");
  const sourceArn = Table.TableArn;
  const [ , partition, , sourceRegion, sourceAccount ] = sourceArn.split(":");
  if (!Account || Account !== sourceAccount || config.targetArn.split(":")[4] !== Account ||
      sourceRegion !== config.region || config.targetArn.split(":")[1] !== partition) {
    throw new Error("This deployment requires source, destination and credentials in the same AWS account and Region");
  }
  if (Table.SSEDescription?.SSEType === "KMS") {
    const keyArn = Table.SSEDescription.KMSMasterKeyArn;
    if (!keyArn) throw new Error("Missing source KMS key ARN");
    const { KeyMetadata } = await aws.kms.send(new DescribeKeyCommand({ KeyId: keyArn }));
    if (KeyMetadata?.KeyManager !== "CUSTOMER") {
      throw new Error("DynamoDB zero-ETL does not support AWS-managed source KMS keys");
    }
  }
  if (config.workgroupName) {
    const { workgroup } = await aws.serverless.send(new GetWorkgroupCommand({
      workgroupName: config.workgroupName,
    }));
    if (!workgroup?.namespaceName || workgroup.status !== "AVAILABLE") {
      throw new Error("Redshift Serverless workgroup must be AVAILABLE");
    }
    const { namespace } = await aws.serverless.send(new GetNamespaceCommand({
      namespaceName: workgroup.namespaceName,
    }));
    if (namespace?.namespaceArn !== config.targetArn) throw new Error("Workgroup does not match REDSHIFT_TARGET_ARN");
    if (!workgroup.configParameters?.some((p) =>
      p.parameterKey === "enable_case_sensitive_identifier" && p.parameterValue === "true")) {
      throw new Error("Enable enable_case_sensitive_identifier on the Serverless workgroup before deploying");
    }
  } else {
    const { Clusters } = await aws.redshift.send(new DescribeClustersCommand({
      ClusterIdentifier: config.clusterIdentifier,
    }));
    const cluster = Clusters?.[0];
    if (cluster?.ClusterNamespaceArn !== config.targetArn || cluster.ClusterStatus !== "available") {
      throw new Error("Provisioned cluster must be available and match REDSHIFT_TARGET_ARN");
    }
    if (cluster.ClusterParameterGroups?.some((group) => group.ParameterApplyStatus !== "in-sync")) {
      throw new Error("Apply cluster parameter changes and reboot before deploying");
    }
    const groupName = cluster.ClusterParameterGroups?.[0]?.ParameterGroupName;
    if (!groupName) throw new Error("Missing cluster parameter group");
    let enabled = false;
    let Marker: string | undefined;
    do {
      const page = await aws.redshift.send(new DescribeClusterParametersCommand({
        ParameterGroupName: groupName, Marker,
      }));
      enabled ||= page.Parameters?.some((p) =>
        p.ParameterName === "enable_case_sensitive_identifier" && p.ParameterValue === "true") ?? false;
      Marker = page.Marker;
    } while (Marker);
    if (!enabled) throw new Error("Enable enable_case_sensitive_identifier in the cluster parameter group before deploying");
  }
  const caseSetting = await query("SHOW enable_case_sensitive_identifier");
  if (!["on", "true"].includes(text(caseSetting[0]?.[0]))) {
    throw new Error("Enable enable_case_sensitive_identifier on the warehouse before deploying");
  }
  const user = await query("SELECT usesuper::varchar FROM pg_user WHERE usename = current_user");
  if (text(user[0]?.[0]) !== "true") {
    throw new Error("Deployment requires a Redshift superuser to inspect integration views and create the destination database");
  }

  let existing: Integration | undefined;
  let Marker: string | undefined;
  do {
    const page = await aws.redshift.send(new DescribeIntegrationsCommand({ Marker }));
    for (const integration of page.Integrations ?? []) {
      if (integration.IntegrationName === config.integrationName ||
          (integration.SourceArn === sourceArn && integration.TargetArn === config.targetArn)) {
        if (integration.SourceArn !== sourceArn || integration.TargetArn !== config.targetArn) {
          throw new Error("Integration name already belongs to a different source or target");
        }
        if (existing) throw new Error("Multiple integrations match this source and target; resolve them manually");
        existing = integration;
      }
    }
    Marker = page.Marker;
  } while (Marker);
  if (existing && ["failed", "deleting", "needs_attention"].includes(existing.Status ?? "")) {
    throw new Error(`Existing integration is ${existing.Status}: ${JSON.stringify(existing.Errors)}`);
  }

  const backups = await aws.dynamo.send(new DescribeContinuousBackupsCommand({ TableName: config.tableName }));
  if (backups.ContinuousBackupsDescription?.PointInTimeRecoveryDescription?.PointInTimeRecoveryStatus !== "ENABLED") {
    console.log(`Enabling PITR on ${config.tableName}`);
    await aws.dynamo.send(new UpdateContinuousBackupsCommand({
      TableName: config.tableName, PointInTimeRecoverySpecification: { PointInTimeRecoveryEnabled: true },
    }));
    await waitFor("DynamoDB PITR", async () => {
      const result = await aws.dynamo.send(new DescribeContinuousBackupsCommand({ TableName: config.tableName }));
      return result.ContinuousBackupsDescription?.PointInTimeRecoveryDescription?.PointInTimeRecoveryStatus === "ENABLED";
    });
  }
  const sid = `ZeroEtl${createHash("sha256").update(`${sourceArn}|${config.targetArn}`).digest("hex").slice(0, 16)}`;
  let tablePolicy: string | undefined;
  let revision = "NO_POLICY";
  try {
    const result = await aws.dynamo.send(new GetTablePolicy({ ResourceArn: sourceArn }));
    if (!result.Policy || !result.RevisionId) throw new Error("Missing DynamoDB policy or revision");
    tablePolicy = result.Policy;
    revision = result.RevisionId;
  } catch (error) {
    if (!(error instanceof PolicyNotFoundException)) throw error;
  }
  const condition = {
    StringEquals: { "aws:SourceAccount": Account },
    ArnLike: { "aws:SourceArn": `arn:${partition}:redshift:${config.region}:${Account}:integration:*` },
  };
  const newTablePolicy = mergeResourcePolicy(tablePolicy, [
    {
      Sid: `${sid}Export`, Effect: "Allow", Principal: { Service: "redshift.amazonaws.com" },
      Action: ["dynamodb:DescribeTable", "dynamodb:ExportTableToPointInTime"],
      Resource: sourceArn, Condition: condition,
    },
    {
      Sid: `${sid}DescribeExport`, Effect: "Allow", Principal: { Service: "redshift.amazonaws.com" },
      Action: "dynamodb:DescribeExport", Resource: `${sourceArn}/export/*`, Condition: condition,
    },
  ]);
  if (newTablePolicy !== tablePolicy) {
    await aws.dynamo.send(new PutTablePolicy({
      ResourceArn: sourceArn, Policy: newTablePolicy, ExpectedRevisionId: revision,
    }));
  }
  let warehousePolicy: string | undefined;
  try {
    warehousePolicy = (await aws.redshift.send(new GetWarehousePolicy({ ResourceArn: config.targetArn }))).ResourcePolicy?.Policy;
  } catch (error) {
    if (!(error instanceof ResourceNotFoundFault)) throw error;
  }
  const newWarehousePolicy = mergeResourcePolicy(warehousePolicy, [{
    Sid: `${sid}Inbound`, Effect: "Allow", Principal: { Service: "redshift.amazonaws.com" },
    Action: "redshift:AuthorizeInboundIntegration", Resource: config.targetArn,
    Condition: { StringEquals: { "aws:SourceArn": sourceArn } },
  }]);
  if (newWarehousePolicy !== warehousePolicy) {
    await aws.redshift.send(new PutWarehousePolicy({ ResourceArn: config.targetArn, Policy: newWarehousePolicy }));
  }
  // Resource policies propagate asynchronously before CreateIntegration can use them.
  await aws.sleep(10_000);
  const integration = existing ?? await aws.redshift.send(new CreateIntegrationCommand({
    IntegrationName: config.integrationName, SourceArn: sourceArn, TargetArn: config.targetArn,
    Description: "Replicate DynamoDB current table state into Redshift",
  }));
  const arn = integration.IntegrationArn;
  if (!arn) throw new Error("Missing integration ARN");
  console.log(`Waiting for integration ${arn}`);
  await waitFor("active integration", async () => {
    const result = (await aws.redshift.send(new DescribeIntegrationsCommand({ IntegrationArn: arn }))).Integrations?.[0];
    if (!result) throw new Error(`Integration ${arn} was not returned`);
    if (["failed", "deleting", "needs_attention"].includes(result.Status ?? "")) {
      throw new Error(`Integration ${result.Status}: ${JSON.stringify(result.Errors)}`);
    }
    return result.Status === "active";
  });
  const integrationId = arn.split(":").at(-1);
  if (!integrationId || !/^[0-9a-f-]+$/.test(integrationId)) throw new Error("Invalid integration ID");
  const parameters = [{ name: "integration", value: integrationId }, { name: "database", value: config.database }];
  const attached = await query(
    "SELECT integration_id, target_database FROM svv_integration WHERE integration_id = :integration OR target_database = :database",
    parameters,
  );
  if (attached.some((row) => text(row[1]) && (text(row[0]) !== integrationId || text(row[1]) !== config.database))) {
    throw new Error("Integration or destination database is already associated with a different database or integration");
  }
  if (!attached.some((row) => text(row[0]) === integrationId && text(row[1]) === config.database)) {
    const databases = await query("SELECT datname FROM pg_database WHERE datname = :database", [parameters[1]!]);
    if (databases.length) throw new Error("Destination database already exists without this integration; choose a new name");
    await query(`CREATE DATABASE "${config.database}" FROM INTEGRATION '${integrationId}'`);
  }
  console.log(`Waiting for initial replication into ${config.database}`);
  await waitFor("synced DynamoDB table", async () => {
    const rows = await query(
      "SELECT table_state, reason FROM svv_integration_table_state WHERE integration_id = :integration AND target_database = :database",
      parameters,
    );
    for (const row of rows) {
      if (["Failed", "Deleted", "DroppedSource"].includes(text(row[0]))) {
        throw new Error(`Table replication ${text(row[0])}: ${text(row[1])}`);
      }
    }
    return rows.length > 0 && rows.every((row) => text(row[0]) === "Synced");
  });
  console.log(`Replication verified: ${config.tableName} -> ${config.database} (${arn})`);
  return { integrationArn: arn, database: config.database };
}
