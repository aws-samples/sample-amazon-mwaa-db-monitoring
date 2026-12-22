# monitoring/

CloudFormation template that deploys a CloudWatch dashboard and three alarms for the
MWAA metadata database. This is the only piece you need to run against an existing
MWAA environment.

The stack is an add-on to the
[Amazon MWAA recommended alarms](https://docs.aws.amazon.com/mwaa/latest/userguide/monitoring-dashboard.html).
It only creates the alarms those don't cover. Scheduler health, database CPU, and the
512 MB freeable-memory warning come from the recommended alarms.

## What it creates

- **1 CloudWatch dashboard** `<EnvironmentName>-DB-Health` with nine widgets:
  1. Database connections (writer and reader)
  2. Freeable memory (writer)
  3. Database CPU utilization (writer)
  4. Write latency (writer)
  5. Disk queue depth (writer)
  6. Write throughput (writer)
  7. Scheduler health: `SchedulerHeartbeat` summed per 5 minutes, with a line at the
     recommended `SchedulerHeartbeat` alarm's threshold (< 1). Missing heartbeats show
     as 0, because the recommended alarm treats missing data as breaching. Scheduler
     CPU and memory utilization are on the right axis.
  8. Tasks (running and queued)
  9. Worker memory utilization (base and additional workers)
- **3 CloudWatch alarms** on the writer database:
  - `<Env>-DB-Connections-Warning` (maximum > 80 for 2 consecutive 5-minute periods)
  - `<Env>-DB-Connections-Critical` (maximum > 120 for 1 minute)
  - `<Env>-DB-FreeableMemory-Critical` (minimum < 256 MB for 1 minute)

  With `EnableSnsNotifications=true`, each alarm notifies when it enters ALARM and
  again when it returns to OK. With `EnableSnsNotifications=false`, the alarms have no
  actions, and you check their state in the CloudWatch console.
- **1 SNS topic** `<EnvironmentName>-mwaa-db-alerts` with an email subscription, created
  only when `EnableSnsNotifications=true` and `ExistingSnsTopicArn` is empty. To reuse
  an existing topic instead, see
  [Share one topic with the MWAA recommended alarms](#share-one-topic-with-the-mwaa-recommended-alarms).
- **1 customer managed KMS key**, created with the topic, that encrypts the topic at rest, with automatic
  yearly rotation. Its key policy lets CloudWatch alarms in this account and Region
  use the key (`kms:Decrypt` and `kms:GenerateDataKey*`), which they need to publish
  to an encrypted topic. The AWS managed `alias/aws/sns` key doesn't work for alarm
  notifications, because its policy can't be edited to allow CloudWatch. The key
  costs $1 per month, plus $1 per month for each of its first two rotations.

All thresholds are parameters — override them to match your environment's baseline.

## Parameters

| Parameter | Default | Description |
|---|---|---|
| `EnvironmentName` | *(required)* | Name of your existing MWAA environment. |
| `EnableSnsNotifications` | *(required)* | `true` to send alarm and OK notifications through SNS. `false` to create no SNS topic, subscription, or KMS key, and leave the alarms without actions. |
| `NotificationEmail` | *(empty)* | Email to subscribe to the new SNS topic. Required when `EnableSnsNotifications=true` and `ExistingSnsTopicArn` is empty. |
| `ExistingSnsTopicArn` | *(empty)* | Reuse an existing topic instead of creating one. Used only when `EnableSnsNotifications=true`. |
| `FreeableMemoryWarningBytes` | `536870912` (512 MB) | Warning line on the freeable memory widget. No alarm is created for it. |
| `FreeableMemoryCriticalBytes` | `268435456` (256 MB) | Critical alarm threshold. |
| `DatabaseConnectionsWarning` | `80` | Warning alarm threshold. |
| `DatabaseConnectionsCritical` | `120` | Critical alarm threshold. |

## Deploy

```bash
./deploy.sh <mwaa-environment-name> <notification-email> [region] [stack-name]
```

Or directly with the AWS CLI:

```bash
aws cloudformation deploy \
  --template-file mwaa-db-monitoring.yaml \
  --stack-name mwaa-db-monitoring \
  --parameter-overrides \
      EnvironmentName=MyMWAAEnvironment \
      EnableSnsNotifications=true \
      NotificationEmail=oncall@example.com
```

`deploy.sh` always sets `EnableSnsNotifications=true`. To deploy without SNS
notifications, use the AWS CLI with `EnableSnsNotifications=false` and leave out
`NotificationEmail`.

If `EnableSnsNotifications=true`, `ExistingSnsTopicArn` is empty, and `NotificationEmail`
is missing, the stack fails with `Parameter validation failed: assertion error:
NotificationEmail is required...` and ends in `ROLLBACK_COMPLETE` without creating
resources. Delete that stack before you deploy again.

To use different thresholds, add them to `--parameter-overrides`, for example
`DatabaseConnectionsWarning=25 DatabaseConnectionsCritical=40`. When you update an
existing stack, `aws cloudformation deploy` and `deploy.sh` keep the stack's current
value for any parameter you don't pass, so changing a default in the template doesn't
change an existing stack's thresholds.

Confirm the SNS subscription email, then open the dashboard URL printed in the stack
outputs.

## Share one topic with the MWAA recommended alarms

If you created the recommended alarms with a notification email, their stack created the
topic `MWAA-<EnvironmentName>-alarm-notifications`. Reuse it so all alarms notify through
one topic and one subscription:

```bash
aws cloudformation deploy \
  --template-file mwaa-db-monitoring.yaml \
  --stack-name mwaa-db-monitoring \
  --parameter-overrides \
      EnvironmentName=MyMWAAEnvironment \
      EnableSnsNotifications=true \
      ExistingSnsTopicArn=arn:aws:sns:<region>:<account-id>:MWAA-MyMWAAEnvironment-alarm-notifications
```

With `ExistingSnsTopicArn` set, this stack creates no topic, subscription, or KMS key,
and ignores `NotificationEmail`. If the existing topic is encrypted, its key policy must
allow `cloudwatch.amazonaws.com` to use the key. Switching an existing stack to a shared
topic deletes the topic and subscription this stack created and schedules its KMS key
for deletion.

The recommended alarms notify only when they enter ALARM. Only this stack's alarms also
send a notification when they return to OK.

## Clean up

If this stack shares the recommended alarms' topic, delete this stack first. Deleting the
`MWAA-alarms-<EnvironmentName>` stack deletes the shared topic and leaves this stack's
alarms with no working notification target.

```bash
aws cloudformation delete-stack --stack-name <stack-name>
```
