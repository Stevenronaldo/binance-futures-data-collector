resource "aws_cloudwatch_log_group" "lambda_logs" {
  for_each = toset([
    "/aws/lambda/binance-futures-collector",
    "/aws/lambda/binance-futures-dispatcher",
    "/aws/lambda/binance-futures-dbt"
  ])

  name              = each.value
  retention_in_days = 30
}

resource "aws_cloudwatch_metric_alarm" "collector_not_running" {
  alarm_name        = "binance-futures-collector-not-running"
  alarm_description = "No Lambda invocation in 24h — the daily schedule is not firing."

  namespace   = "AWS/Lambda"
  metric_name = "Invocations"
  dimensions = {
    FunctionName = aws_lambda_function.collector.function_name
  }

  statistic           = "Sum"
  period              = 86400
  evaluation_periods  = 1
  comparison_operator = "LessThanThreshold"
  threshold           = 1

  # Invocations is not published at all when the function never runs,
  # so missing data must count as breaching or the alarm never fires.
  treat_missing_data = "breaching"

  alarm_actions = [aws_sns_topic.lambda_error_notification.arn]
  ok_actions    = [aws_sns_topic.lambda_error_notification.arn]
}

resource "aws_cloudwatch_metric_alarm" "symbols_dlq_not_empty" {
  alarm_name        = "binance-futures-symbols-dlq-not-empty"
  alarm_description = "A symbol message failed every retry and landed in the dead-letter queue: that symbol was not collected."

  namespace   = "AWS/SQS"
  metric_name = "ApproximateNumberOfMessagesVisible"
  dimensions = {
    QueueName = aws_sqs_queue.symbols_dlq.name
  }

  statistic           = "Maximum"
  period              = 3600
  evaluation_periods  = 1
  comparison_operator = "GreaterThanThreshold"
  threshold           = 0

  # No data means nothing to report (e.g. an idle queue), not a failure.
  treat_missing_data = "notBreaching"

  alarm_actions = [aws_sns_topic.lambda_error_notification.arn]
  ok_actions    = [aws_sns_topic.lambda_error_notification.arn]
}

resource "aws_cloudwatch_metric_alarm" "dbt_failed" {
  alarm_name        = "binance-futures-dbt-failed"
  alarm_description = "dbt build failed. Check the log group /aws/lambda/binance-futures-dbt."

  namespace   = "AWS/Lambda"
  metric_name = "Errors"
  dimensions = {
    FunctionName = aws_lambda_function.dbt.function_name
  }

  statistic           = "Sum"
  period              = 3600
  evaluation_periods  = 1
  comparison_operator = "GreaterThanThreshold"
  threshold           = 0

  # Errors is only published when the function runs (about 3 minutes a day), so
  # missing data is normal. If it counted as breaching, the alarm would stay on
  # all day and a real failure would not change its state or send an email.
  treat_missing_data = "notBreaching"

  alarm_actions = [aws_sns_topic.lambda_error_notification.arn]
  ok_actions    = [aws_sns_topic.lambda_error_notification.arn]
}

resource "aws_cloudwatch_metric_alarm" "dbt_not_running" {
  alarm_name        = "binance-futures-dbt-not-running"
  alarm_description = "No Lambda invocation in 24h — the daily schedule is not firing."

  namespace   = "AWS/Lambda"
  metric_name = "Invocations"
  dimensions = {
    FunctionName = aws_lambda_function.dbt.function_name
  }

  statistic           = "Sum"
  period              = 86400
  evaluation_periods  = 1
  comparison_operator = "LessThanThreshold"
  threshold           = 1

  # Invocations is not published at all when the function never runs,
  # so missing data must count as breaching or the alarm never fires.
  treat_missing_data = "breaching"

  alarm_actions = [aws_sns_topic.lambda_error_notification.arn]
  ok_actions    = [aws_sns_topic.lambda_error_notification.arn]
}

