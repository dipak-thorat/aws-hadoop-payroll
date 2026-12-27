mock_provider "aws" {}

variables {
  region = "us-east-1"
  topic_arn = "arn:aws:sns:us-east-1:123456789012:demo"
}

run "alarm_plan" {
  command = plan
  assert {
    condition     = aws_cloudwatch_metric_alarm.failure.threshold == 0
    error_message = "Unexpected alarm policy."
  }
}
