export const pipelineName = "EventBridgeSnsDemo";
const ref = (name: string) => ({ Ref: name });
const arn = (name: string) => ({ "Fn::GetAtt": [name, "Arn"] });
const sub = (value: string) => ({ "Fn::Sub": value });
const statement = (Action: string | string[], Resource: unknown, extra: Record<string, unknown> = {}) =>
  ({ Effect: "Allow", Action, Resource, ...extra });
const policy = (Statement: unknown[]) => ({ Version: "2012-10-17", Statement });
const tags = [{ Key: "Pipeline", Value: pipelineName }];
const account = "${AWS::AccountId}";
const region = "${AWS::Region}";
const partition = "${AWS::Partition}";
const tableArn = sub(`arn:${partition}:dynamodb:${region}:${account}:table/${pipelineName}-Table`);
const topicArn = sub(`arn:${partition}:sns:${region}:${account}:${pipelineName}-Topic`);
const queueArn = sub(`arn:${partition}:sqs:${region}:${account}:${pipelineName}-Queue`);
const bucketName = sub(`eventbridgesnsdemo-${account}-${region}-encrypted`);
const objectsArn = sub(`arn:${partition}:s3:::eventbridgesnsdemo-${account}-${region}-encrypted/events/*`);
const roleArn = (suffix: string) => sub(`arn:${partition}:iam::${account}:role/${pipelineName}-${suffix}`);
const via = (service: string) => ({
  StringEquals: {
    "kms:ViaService": sub(`${service}.${region}.amazonaws.com`),
    "kms:CallerAccount": ref("AWS::AccountId"),
  },
});
const assume = (service: string, sourceArn: unknown) => policy([
  statement("sts:AssumeRole", undefined, {
    Principal: { Service: service },
    Condition: { StringEquals: { "aws:SourceAccount": ref("AWS::AccountId") }, ArnEquals: { "aws:SourceArn": sourceArn } },
  }),
]);

export function createTemplate(code: string, deployerArn: string) {
  const key = (suffix: string, uses: unknown[]) => ({
    Type: "AWS::KMS::Key",
    DeletionPolicy: "Retain",
    UpdateReplacePolicy: "Retain",
    Properties: {
      Description: `${pipelineName}-${suffix} CMK`,
      EnableKeyRotation: true,
      Tags: [{ Key: "Name", Value: `${pipelineName}-${suffix}-Key` }, ...tags],
      KeyPolicy: policy([
        statement([
          "kms:DescribeKey", "kms:GetKeyPolicy", "kms:PutKeyPolicy", "kms:ListResourceTags",
          "kms:TagResource", "kms:UntagResource", "kms:EnableKeyRotation", "kms:DisableKeyRotation",
          "kms:GetKeyRotationStatus", "kms:UpdateKeyDescription", "kms:EnableKey", "kms:DisableKey",
          "kms:ScheduleKeyDeletion", "kms:CancelKeyDeletion",
        ], "*", { Principal: { AWS: deployerArn } }),
        ...uses,
      ]),
    },
  });
  const keyUse = (principal: unknown, actions: string[], Condition: unknown) =>
    statement(actions, "*", { Principal: principal, Condition });
  const tableCondition = {
    ...via("dynamodb"),
    StringEquals: {
      ...via("dynamodb").StringEquals,
      "kms:EncryptionContext:aws:dynamodb:tableName": `${pipelineName}-Table`,
      "kms:EncryptionContext:aws:dynamodb:subscriberId": ref("AWS::AccountId"),
    },
  };
  const s3Condition = { ...via("s3"), StringLike: { "kms:EncryptionContext:aws:s3:arn": objectsArn } };
  const sqsCondition = {
    StringEquals: {
      "kms:ViaService": sub(`sqs.${region}.amazonaws.com`),
      "kms:EncryptionContext:aws:sqs:arn": queueArn,
    },
  };
  const consumerCondition = {
    StringEquals: { ...sqsCondition.StringEquals, ...via("sqs").StringEquals },
  };
  const topicCondition = {
    StringEquals: { ...via("sns").StringEquals, "kms:EncryptionContext:aws:sns:topicArn": topicArn },
  };
  const resources: Record<string, unknown> = {
    TableRole: {
      Type: "AWS::IAM::Role",
      Properties: {
        RoleName: `${pipelineName}-TableRole`,
        AssumeRolePolicyDocument: policy([statement("sts:AssumeRole", undefined, { Principal: { AWS: deployerArn } })]),
        Tags: tags,
      },
    },
    PipeRole: {
      Type: "AWS::IAM::Role",
      Properties: {
        RoleName: `${pipelineName}-PipeRole`,
        AssumeRolePolicyDocument: assume("pipes.amazonaws.com", sub(`arn:${partition}:pipes:${region}:${account}:pipe/${pipelineName}-Pipe`)),
        Tags: tags,
      },
    },
    WriterRole: {
      Type: "AWS::IAM::Role",
      Properties: {
        RoleName: `${pipelineName}-LambdaRole`,
        AssumeRolePolicyDocument: policy([statement("sts:AssumeRole", undefined, { Principal: { Service: "lambda.amazonaws.com" } })]),
        Tags: tags,
      },
    },
    TableKey: key("DynamoDB", [
      keyUse({ AWS: [deployerArn, roleArn("TableRole")] }, ["kms:Decrypt", "kms:GenerateDataKey", "kms:DescribeKey"], tableCondition),
      keyUse({ AWS: roleArn("PipeRole") }, ["kms:Decrypt"], { StringEquals: { "kms:CallerAccount": ref("AWS::AccountId") } }),
      keyUse({ AWS: deployerArn }, ["kms:CreateGrant"], {
        Bool: { "kms:GrantIsForAWSResource": "true" }, ...via("dynamodb"),
      }),
    ]),
    TopicKey: key("SNS", [
      keyUse({ AWS: roleArn("PipeRole") }, ["kms:Decrypt", "kms:GenerateDataKey"], topicCondition),
    ]),
    QueueKey: key("SQS", [
      keyUse({ Service: "sns.amazonaws.com" }, ["kms:Decrypt", "kms:GenerateDataKey"], sqsCondition),
      keyUse({ AWS: roleArn("LambdaRole") }, ["kms:Decrypt"], consumerCondition),
    ]),
    ArchiveKey: key("S3", [
      keyUse({ AWS: roleArn("LambdaRole") }, ["kms:GenerateDataKey"], s3Condition),
      keyUse({ AWS: deployerArn }, ["kms:Decrypt"], s3Condition),
    ]),
    Table: {
      Type: "AWS::DynamoDB::Table",
      DeletionPolicy: "Retain", UpdateReplacePolicy: "Retain",
      Properties: {
        TableName: `${pipelineName}-Table`, BillingMode: "PAY_PER_REQUEST",
        AttributeDefinitions: [{ AttributeName: "alertInstanceId", AttributeType: "S" }],
        KeySchema: [{ AttributeName: "alertInstanceId", KeyType: "HASH" }],
        StreamSpecification: { StreamViewType: "NEW_IMAGE" },
        SSESpecification: { SSEEnabled: true, SSEType: "KMS", KMSMasterKeyId: arn("TableKey") },
        Tags: tags,
      },
    },
    Topic: {
      Type: "AWS::SNS::Topic",
      Properties: { TopicName: `${pipelineName}-Topic`, KmsMasterKeyId: arn("TopicKey"), Tags: tags },
    },
    Queue: {
      Type: "AWS::SQS::Queue",
      Properties: {
        QueueName: `${pipelineName}-Queue`, KmsMasterKeyId: arn("QueueKey"),
        VisibilityTimeout: 180, MessageRetentionPeriod: 1209600, Tags: tags,
      },
    },
    QueuePolicy: {
      Type: "AWS::SQS::QueuePolicy",
      Properties: {
        Queues: [ref("Queue")],
        PolicyDocument: policy([statement("sqs:SendMessage", queueArn, {
          Principal: { Service: "sns.amazonaws.com" },
          Condition: { ArnEquals: { "aws:SourceArn": topicArn }, StringEquals: { "aws:SourceAccount": ref("AWS::AccountId") } },
        })]),
      },
    },
    Subscription: {
      Type: "AWS::SNS::Subscription", DependsOn: "QueuePolicy",
      Properties: { TopicArn: ref("Topic"), Protocol: "sqs", Endpoint: arn("Queue"), RawMessageDelivery: true },
    },
    Archive: {
      Type: "AWS::S3::Bucket",
      DeletionPolicy: "Retain", UpdateReplacePolicy: "Retain",
      Properties: {
        BucketName: bucketName,
        OwnershipControls: { Rules: [{ ObjectOwnership: "BucketOwnerEnforced" }] },
        PublicAccessBlockConfiguration: {
          BlockPublicAcls: true, BlockPublicPolicy: true, IgnorePublicAcls: true, RestrictPublicBuckets: true,
        },
        BucketEncryption: { ServerSideEncryptionConfiguration: [{
          ServerSideEncryptionByDefault: { SSEAlgorithm: "aws:kms", KMSMasterKeyID: arn("ArchiveKey") },
          BucketKeyEnabled: false,
        }] },
        Tags: tags,
      },
    },
    ArchivePolicy: {
      Type: "AWS::S3::BucketPolicy",
      Properties: {
        Bucket: ref("Archive"),
        PolicyDocument: policy([
          { Effect: "Deny", Principal: "*", Action: "s3:*", Resource: [arn("Archive"), sub(`arn:${partition}:s3:::eventbridgesnsdemo-${account}-${region}-encrypted/*`)],
            Condition: { Bool: { "aws:SecureTransport": "false" } } },
          { Effect: "Deny", Principal: "*", Action: "s3:PutObject", Resource: sub(`arn:${partition}:s3:::eventbridgesnsdemo-${account}-${region}-encrypted/*`),
            Condition: { StringNotEquals: { "s3:x-amz-server-side-encryption": "aws:kms" } } },
          { Effect: "Deny", Principal: "*", Action: "s3:PutObject", Resource: sub(`arn:${partition}:s3:::eventbridgesnsdemo-${account}-${region}-encrypted/*`),
            Condition: { StringNotEquals: { "s3:x-amz-server-side-encryption-aws-kms-key-id": arn("ArchiveKey") } } },
        ]),
      },
    },
    LogGroup: {
      Type: "AWS::Logs::LogGroup",
      Properties: { LogGroupName: `/aws/lambda/${pipelineName}-Writer`, RetentionInDays: 14, Tags: tags },
    },
    TableRolePolicy: {
      Type: "AWS::IAM::Policy",
      Properties: {
        PolicyName: `${pipelineName}-TableAccess`, Roles: [ref("TableRole")],
        PolicyDocument: policy([
          statement(["dynamodb:PutItem", "dynamodb:UpdateItem", "dynamodb:DeleteItem", "dynamodb:GetItem"], tableArn),
          statement(["kms:Decrypt", "kms:GenerateDataKey", "kms:DescribeKey"], arn("TableKey"), { Condition: tableCondition }),
        ]),
      },
    },
    PipeRolePolicy: {
      Type: "AWS::IAM::Policy",
      Properties: {
        PolicyName: `${pipelineName}-PipeAccess`, Roles: [ref("PipeRole")],
        PolicyDocument: policy([
          statement(["dynamodb:DescribeStream", "dynamodb:GetRecords", "dynamodb:GetShardIterator", "dynamodb:ListStreams"], { "Fn::GetAtt": ["Table", "StreamArn"] }),
          statement("kms:Decrypt", arn("TableKey"), { Condition: { StringEquals: { "kms:CallerAccount": ref("AWS::AccountId") } } }),
          statement("sns:Publish", topicArn),
          statement(["kms:Decrypt", "kms:GenerateDataKey"], arn("TopicKey"), { Condition: topicCondition }),
        ]),
      },
    },
    WriterRolePolicy: {
      Type: "AWS::IAM::Policy",
      Properties: {
        PolicyName: `${pipelineName}-LambdaAccess`, Roles: [ref("WriterRole")],
        PolicyDocument: policy([
          statement(["sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:GetQueueAttributes"], queueArn),
          statement("kms:Decrypt", arn("QueueKey"), { Condition: consumerCondition }),
          statement("s3:PutObject", objectsArn),
          statement("kms:GenerateDataKey", arn("ArchiveKey"), { Condition: s3Condition }),
          statement(["logs:CreateLogStream", "logs:PutLogEvents"], sub(`arn:${partition}:logs:${region}:${account}:log-group:/aws/lambda/${pipelineName}-Writer:log-stream:*`)),
        ]),
      },
    },
    Writer: {
      Type: "AWS::Lambda::Function", DependsOn: ["WriterRolePolicy", "LogGroup"],
      Properties: {
        FunctionName: `${pipelineName}-Writer`, Runtime: "nodejs24.x",
        Handler: "index.handler", Role: arn("WriterRole"), Timeout: 30, MemorySize: 256,
        Code: { ZipFile: code },
        Environment: { Variables: { ARCHIVE_BUCKET: ref("Archive"), ARCHIVE_KEY_ARN: arn("ArchiveKey") } },
        Tags: tags,
      },
    },
    EventSource: {
      Type: "AWS::Lambda::EventSourceMapping",
      Properties: {
        FunctionName: ref("Writer"), EventSourceArn: arn("Queue"), BatchSize: 10,
        MaximumBatchingWindowInSeconds: 5, FunctionResponseTypes: ["ReportBatchItemFailures"],
        ScalingConfig: { MaximumConcurrency: 2 }, Enabled: true,
      },
    },
    Pipe: {
      Type: "AWS::Pipes::Pipe", DependsOn: ["PipeRolePolicy", "Subscription", "EventSource"],
      Properties: {
        Name: `${pipelineName}-Pipe`, RoleArn: arn("PipeRole"),
        Source: { "Fn::GetAtt": ["Table", "StreamArn"] }, Target: ref("Topic"), DesiredState: "RUNNING",
        SourceParameters: {
          FilterCriteria: { Filters: [{ Pattern: JSON.stringify({ eventName: ["INSERT", "MODIFY"] }) }] },
          DynamoDBStreamParameters: { StartingPosition: "TRIM_HORIZON", BatchSize: 1, MaximumRetryAttempts: 3, MaximumRecordAgeInSeconds: 86400 },
        },
        TargetParameters: { InputTemplate: '{"NewImage": <$.dynamodb.NewImage>}' },
        Tags: { Pipeline: pipelineName },
      },
    },
  };
  // Key policies name role ARNs to avoid cycles through the data resources.
  for (const name of ["TableKey", "TopicKey", "QueueKey", "ArchiveKey"]) {
    const resource = resources[name] as Record<string, unknown>;
    resource.DependsOn = name === "TableKey" ? ["TableRole", "PipeRole"] : name === "TopicKey" ? "PipeRole" : "WriterRole";
  }
  return {
    AWSTemplateFormatVersion: "2010-09-09",
    Description: `${pipelineName}: isolated CMK-encrypted DynamoDB to SNS to SQS to Lambda to flat S3 JSON`,
    Resources: resources,
    Outputs: {
      TableName: { Value: ref("Table") }, TableRoleArn: { Value: arn("TableRole") },
      PipeName: { Value: ref("Pipe") }, TopicArn: { Value: ref("Topic") },
      QueueUrl: { Value: ref("Queue") }, BucketName: { Value: ref("Archive") },
      WriterName: { Value: ref("Writer") },
      TableKeyArn: { Value: arn("TableKey") }, TopicKeyArn: { Value: arn("TopicKey") },
      QueueKeyArn: { Value: arn("QueueKey") }, ArchiveKeyArn: { Value: arn("ArchiveKey") },
    },
  };
}
