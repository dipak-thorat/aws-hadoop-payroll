"""Send a terminal event from the workflow runner."""
import argparse


def send(client, state):
    if state not in ("success", "failure"):
        raise ValueError("Unknown outcome")
    client.put_metric_data(Namespace="Portfolio/Pipelines", MetricData=[
        dict(MetricName=metric, Value=int(state == outcome), Unit="Count",
             Dimensions=[dict(Name="Project", Value="aws-hadoop-payroll")])
        for metric, outcome in (("FailedRuns", "failure"), ("SuccessfulRuns", "success"))
    ])


if __name__ == "__main__":
    import boto3
    parser = argparse.ArgumentParser()
    parser.add_argument("state", choices=["success", "failure"])
    send(boto3.client("cloudwatch"), parser.parse_args().state)
