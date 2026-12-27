# Pipeline failure monitoring

Run from this folder with Terraform 1.9.8. The workflow checks configuration and evaluates a mock plan without cloud credentials.

```sh
terraform init -backend=false
terraform validate
terraform test
```

Set TF_VAR_region and TF_VAR_topic_arn for an existing SNS topic with confirmed subscribers in the same region. Configure the AWS role separately. At the final workflow state, run `python outcome.py failure` or `python outcome.py success` with AWS_DEFAULT_REGION set. The runner needs boto3 and permission to publish metrics. Emit once per terminal run. The dashboard counts emitted events. Repeated emission inflates the count. Missing metrics are inconclusive. Monitor scheduler health separately.

An operator can run `terraform plan` separately in a sandbox. This module manages monitoring only. Deployment, notification delivery and billing require an authorized cloud environment. No cloud changes run from CI.

## Recovery

1. Capture the run ID, source manifest and last successful checkpoint.
2. Inspect rejected data, duplicate keys, stage failures and permissions. Do not advance a failed checkpoint.
3. Correct the source or configuration, retry with the same immutable inputs, then compare counts and totals before releasing reports.
4. Confirm the recovery in monitoring. Test alerts with a controlled failure in a sandbox.
