export const PREFIX = "EventBridgeSnsDemo";
const ref = (name: string) => ({ Ref: name });
const arn = (name: string) => ({ "Fn::GetAtt": [name, "Arn"] });
const sub = (value: string) => ({ "Fn::Sub": value });
const policy = (Statement: object[]) => ({ Version: "2012-10-17", Statement });
const allow = (Action: string[], Resource: unknown) => ({ Effect: "Allow", Action, Resource });
const trust = (service: string, conditions?: object) => policy([{
  Effect: "Allow", Principal: { Service: service }, Action: "sts:AssumeRole",
  ...(conditions ? { Condition: conditions } : {}),
}]);
const dlq = (suffix: string) => ({
  Type: "AWS::SQS::Queue",
  Properties: {
    QueueName: `${PREFIX}-${suffix}`, SqsManagedSseEnabled: true,
    MessageRetentionPeriod: 1209600,
  },
});

export function createTemplate(writerCode: string) {
  return {
    AWSTemplateFormatVersion: "2010-09-09",
    Description: `${PREFIX}: DynamoDB -> Pipe -> SNS(Standard) -> SQS(Standard) -> Lambda -> S3`,
    Resources: {
      Table: {
        Type: "AWS::DynamoDB::Table", DeletionPolicy: "RetainExceptOnCreate", UpdateReplacePolicy: "Retain",
        Properties: {
          TableName: `${PREFIX}-AlertsTable`, BillingMode: "PAY_PER_REQUEST",
          AttributeDefinitions: [{ AttributeName: "alertInstanceId", AttributeType: "S" }],
          KeySchema: [{ AttributeName: "alertInstanceId", KeyType: "HASH" }],
          StreamSpecification: { StreamViewType: "NEW_IMAGE" },
        },
      },
      Bucket: {
        Type: "AWS::S3::Bucket", DeletionPolicy: "RetainExceptOnCreate", UpdateReplacePolicy: "Retain",
        Properties: {
          BucketName: sub("eventbridgesnsdemo-${AWS::AccountId}-${AWS::Region}-alerts"),
          PublicAccessBlockConfiguration: {
            BlockPublicAcls: true, IgnorePublicAcls: true,
            BlockPublicPolicy: true, RestrictPublicBuckets: true,
          },
          BucketEncryption: {
            ServerSideEncryptionConfiguration: [{
              ServerSideEncryptionByDefault: { SSEAlgorithm: "AES256" },
            }],
          },
        },
      },
      Topic: {
        Type: "AWS::SNS::Topic",
        Properties: { TopicName: `${PREFIX}-Topic`, FifoTopic: false },
      },
      PipeDlq: dlq("PipeDlq"),
      DeliveryDlq: dlq("SnsDeliveryDlq"),
      WriterDlq: dlq("WriterDlq"),
      Queue: {
        Type: "AWS::SQS::Queue",
        Properties: {
          QueueName: `${PREFIX}-Queue`, SqsManagedSseEnabled: true,
          VisibilityTimeout: 420, MessageRetentionPeriod: 1209600,
          RedrivePolicy: { deadLetterTargetArn: arn("WriterDlq"), maxReceiveCount: 5 },
        },
      },
      QueuePolicy: {
        Type: "AWS::SQS::QueuePolicy",
        Properties: {
          Queues: [ref("Queue"), ref("DeliveryDlq")],
          PolicyDocument: policy([{
            Effect: "Allow", Principal: { Service: "sns.amazonaws.com" },
            Action: "sqs:SendMessage", Resource: [arn("Queue"), arn("DeliveryDlq")],
            Condition: { ArnEquals: { "aws:SourceArn": ref("Topic") } },
          }]),
        },
      },
      Subscription: {
        Type: "AWS::SNS::Subscription", DependsOn: "QueuePolicy",
        Properties: {
          TopicArn: ref("Topic"), Protocol: "sqs", Endpoint: arn("Queue"),
          RawMessageDelivery: true,
          RedrivePolicy: { deadLetterTargetArn: arn("DeliveryDlq") },
        },
      },
      WriterLogs: {
        Type: "AWS::Logs::LogGroup",
        Properties: {
          LogGroupName: `/aws/lambda/${PREFIX}-Writer`, RetentionInDays: 14,
        },
      },
      WriterRole: {
        Type: "AWS::IAM::Role",
        Properties: {
          RoleName: `${PREFIX}-WriterRole`,
          AssumeRolePolicyDocument: trust("lambda.amazonaws.com"),
          Policies: [{
            PolicyName: `${PREFIX}-WriterAccess`,
            PolicyDocument: policy([
              allow(["sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:GetQueueAttributes"], arn("Queue")),
              allow(["s3:GetObject", "s3:PutObject"], sub("${Bucket.Arn}/events/*")),
              allow(["s3:ListBucket"], arn("Bucket")),
              allow(["logs:CreateLogStream", "logs:PutLogEvents"], arn("WriterLogs")),
            ]),
          }],
        },
      },
      Writer: {
        Type: "AWS::Lambda::Function",
        Properties: {
          FunctionName: `${PREFIX}-Writer`, Runtime: "nodejs22.x",
          Handler: "index.handler", Role: arn("WriterRole"), Timeout: 60, MemorySize: 512,
          Environment: { Variables: { BUCKET_NAME: ref("Bucket") } },
          Code: { ZipFile: writerCode },
        },
      },
      Mapping: {
        Type: "AWS::Lambda::EventSourceMapping",
        Properties: {
          FunctionName: ref("Writer"), EventSourceArn: arn("Queue"), Enabled: true,
          BatchSize: 100, MaximumBatchingWindowInSeconds: 60,
          FunctionResponseTypes: ["ReportBatchItemFailures"],
          ScalingConfig: { MaximumConcurrency: 2 },
        },
      },
      PipeRole: {
        Type: "AWS::IAM::Role",
        Properties: {
          RoleName: `${PREFIX}-PipeRole`,
          AssumeRolePolicyDocument: trust("pipes.amazonaws.com", {
            StringEquals: { "aws:SourceAccount": ref("AWS::AccountId") },
            ArnEquals: {
              "aws:SourceArn": sub("arn:${AWS::Partition}:pipes:${AWS::Region}:${AWS::AccountId}:pipe/EventBridgeSnsDemo-Pipe"),
            },
          }),
          Policies: [{
            PolicyName: `${PREFIX}-PipeAccess`,
            PolicyDocument: policy([
              allow([
                "dynamodb:DescribeStream", "dynamodb:GetRecords",
                "dynamodb:GetShardIterator", "dynamodb:ListStreams",
              ], { "Fn::GetAtt": ["Table", "StreamArn"] }),
              allow(["sns:Publish"], ref("Topic")),
              allow(["sqs:SendMessage"], arn("PipeDlq")),
            ]),
          }],
        },
      },
      Pipe: {
        Type: "AWS::Pipes::Pipe", DependsOn: ["Subscription", "Mapping"],
        Properties: {
          Name: `${PREFIX}-Pipe`, RoleArn: arn("PipeRole"), DesiredState: "RUNNING",
          Source: { "Fn::GetAtt": ["Table", "StreamArn"] }, Target: ref("Topic"),
          SourceParameters: {
            FilterCriteria: { Filters: [{ Pattern: JSON.stringify({ eventName: ["INSERT", "MODIFY"] }) }] },
            DynamoDBStreamParameters: {
              StartingPosition: "TRIM_HORIZON", BatchSize: 1,
              MaximumRetryAttempts: 10, MaximumRecordAgeInSeconds: 86400,
              DeadLetterConfig: { Arn: arn("PipeDlq") },
            },
          },
        },
      },
    },
    Outputs: {
      TableName: { Value: ref("Table") },
      BucketName: { Value: ref("Bucket") },
      TopicArn: { Value: ref("Topic") },
      QueueUrl: { Value: ref("Queue") },
      PipeName: { Value: ref("Pipe") },
      FunctionName: { Value: ref("Writer") },
    },
  };
}
