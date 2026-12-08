# setup/

Optional CloudFormation template that provisions a disposable MWAA environment for
testing the dashboard end to end. **Do not use this for production workloads.**

## What it creates

- A dedicated VPC with 2 public and 2 private subnets across 2 AZs, plus two NAT
  gateways.
- A security group configured for MWAA (all-self ingress, all egress).
- An S3 bucket for DAGs with versioning, server-side encryption, and public access
  blocked. The bucket has `DeletionPolicy: Retain` — `destroy.sh` empties and
  deletes it explicitly.
- An S3 bucket, `<EnvironmentName>-access-logs-<account-id>-<region>`, that receives
  the DAGs bucket's server access logs. Its bucket policy lets only the S3 logging
  service write logs, and rejects requests that don't use TLS. Logs can take a few
  hours to start arriving. The bucket also has `DeletionPolicy: Retain`, and
  `destroy.sh` doesn't delete it.

  > **Note:** The access-logs bucket also logs its own access to itself, only so
  > that security scanners that require logging on every S3 bucket pass (checkov
  > `CKV_AWS_18`). AWS recommends against this: a bucket that logs to itself
  > creates an endless stream of small log objects. To follow
  > [AWS best practice](https://docs.aws.amazon.com/AmazonS3/latest/userguide/enable-server-access-logging.html),
  > remove `LoggingConfiguration` from `AccessLogsBucket` and the
  > `S3ServerAccessLogsFromSelf` statement from `AccessLogsBucketPolicy`.
- An IAM execution role for the MWAA environment.
- An MWAA environment (default: `mw1.small`, Airflow 2.10.3, public webserver) with
  scheduler, task, and worker logging enabled.

## Parameters

| Parameter | Default | Notes |
|---|---|---|
| `EnvironmentName` | `mwaa-test` | Used as name prefix for all resources. |
| `AirflowVersion` | `2.10.3` | |
| `EnvironmentClass` | `mw1.small` | Smallest class — easiest to stress in the simulation. |
| `MinWorkers` / `MaxWorkers` | `1` / `2` | |
| `WebserverAccessMode` | `PUBLIC_ONLY` | Set to `PRIVATE_ONLY` for production-like isolation. |
| `VpcCidr` | `10.192.0.0/16` | |

## Cost note

An idle `mw1.small` MWAA environment plus two NAT gateways costs roughly **$30-40
per day** in `us-east-1`. Destroy the stack when you're done.

## Deploy

```bash
./deploy.sh <environment-name> <region>
```

Stack creation takes 20-30 minutes.

## Verify deployment

After the stack completes:

1. Check the CloudFormation stack status:
   ```bash
   aws cloudformation describe-stacks --stack-name <environment-name> \
     --query "Stacks[0].StackStatus"
   ```
2. Verify the MWAA environment is available:
   ```bash
   aws mwaa get-environment --name <environment-name> \
     --query "Environment.Status"
   ```
   The status should be `AVAILABLE`.
3. Note the DAGs bucket name from the stack outputs for use in the simulation
   step:
   ```bash
   aws cloudformation describe-stacks --stack-name <environment-name> \
     --query "Stacks[0].Outputs[?OutputKey=='DagsBucketName'].OutputValue" \
     --output text
   ```

## Destroy

**Warning:** The destroy script permanently deletes the S3 bucket and all DAGs
stored in it. This action cannot be undone. Back up any DAGs you want to keep
before running the destroy script.

```bash
./destroy.sh <environment-name> <region>
```

The script deletes the stack and then empties and deletes the retained S3 bucket.
