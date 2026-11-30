# sample-amazon-mwaa-db-monitoring

Proactive monitoring of Amazon MWAA database health using Amazon CloudWatch.

This repository accompanies the AWS Big Data Blog post *"Proactive monitoring of Amazon
MWAA database health using Amazon CloudWatch"*. It provides a CloudFormation template
that deploys a pre-built CloudWatch dashboard and alarms for the MWAA metadata
database, plus an optional test harness (MWAA environment + simulation DAGs) you can
use to validate the dashboard end to end before deploying against production.

## What's in here

| Folder | Purpose |
|---|---|
| `monitoring/` | The CloudWatch dashboard and alarms template. This is the only thing you need to deploy against an existing MWAA environment. |
| `setup/` | Optional CloudFormation template that provisions a disposable MWAA environment (VPC, S3 bucket, IAM, MWAA) for testing the dashboard. |
| `simulation/` | Airflow DAGs that drive realistic load against the MWAA metadata database, including one that reproduces a connection-storm memory spike to exercise the alarms. |

## Prerequisites

- An Amazon MWAA environment. Use the optional `setup/` template to create a
  disposable one, or point the monitoring stack at an existing environment.
- The S3 DAGs bucket name for your MWAA environment (only needed if you run the
  simulation DAGs). The `setup/` stack exports this as a stack output.
- AWS CLI installed and configured with credentials for the target account and
  Region.
- IAM permissions to create CloudFormation, CloudWatch, SNS, and KMS resources, and
  access to trigger DAGs via an MWAA CLI token.

> **Cost note:** The `monitoring/` stack creates CloudWatch alarms, an SNS
> topic, and a KMS key that encrypts the topic, which are billable. CloudWatch
> alarms cost about $0.10 per alarm per month, SNS charges apply per
> notification, and the KMS key costs $1 per month plus $1 per month for each
> of its first two yearly rotations. The optional `setup/` stack
> provisions an MWAA environment, NAT gateways, and Elastic IPs, which incur
> additional hourly charges. See the
> [CloudWatch pricing](https://aws.amazon.com/cloudwatch/pricing/),
> [Amazon SNS pricing](https://aws.amazon.com/sns/pricing/),
> [AWS KMS pricing](https://aws.amazon.com/kms/pricing/), and
> [Amazon MWAA pricing](https://aws.amazon.com/managed-workflows-for-apache-airflow/pricing/)
> pages for details. Remember to delete the stacks when you are done.

## Quick start

If you already have an MWAA environment:

```bash
cd monitoring/
./deploy.sh <environment-name> <notification-email>
```

After deployment completes:

1. Confirm the SNS subscription by choosing the link in the confirmation email.
2. Open the CloudWatch console and verify the `<environment-name>-DB-Health`
   dashboard appears.
3. Verify that three alarms are created and in the `OK` (or `INSUFFICIENT_DATA`)
   state.

If you want a disposable test environment first:

```bash
cd setup/
./deploy.sh mwaa-test us-east-1

cd ../simulation/
./upload_dags.sh <dags-bucket-from-setup-output>

cd ../monitoring/
./deploy.sh mwaa-test <notification-email>

cd ../simulation/
./trigger_simulation.sh mwaa-test memory_pressure
```

After the test environment stack is created (this takes 20-30 minutes):

1. Open the MWAA console and verify the environment status is `Available`.
2. Note the DAGs bucket name from the `setup` stack outputs (`DagsBucketName`).
3. Open the Airflow UI (the `WebserverUrl` stack output) to confirm the web
   server is responding.

After running `upload_dags.sh`:

1. Verify the DAGs appear in the bucket: `aws s3 ls s3://<dags-bucket>/dags/`.
2. Open the Airflow UI and confirm the DAGs are visible.

After running `trigger_simulation.sh`:

1. Check the Airflow UI to confirm the DAG run started.
2. Monitor the CloudWatch dashboard for the expected metric changes.

See each folder's `README.md` for details.

## Architecture

![architecture](docs/architecture.png)

1. MWAA publishes container, queue, and database metrics to the `AWS/MWAA` CloudWatch
   namespace, and scheduler heartbeat to `AmazonMWAA`.
2. The `monitoring/` stack creates a dashboard that visualizes the database-relevant
   metrics side by side, plus three alarms covering connection count (warning and
   critical) and critically low freeable memory. Scheduler health and the 512 MB
   freeable-memory warning come from the MWAA recommended alarms.
3. Alarms publish to an SNS topic which emails the notification address you provide.

## Security

See [CONTRIBUTING](CONTRIBUTING.md#security-issue-notifications) for more information.

## License

This library is licensed under the MIT-0 License. See the [LICENSE](LICENSE) file.
