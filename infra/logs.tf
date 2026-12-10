resource "aws_cloudwatch_log_group" "lambda_collector" {
  name              = "/aws/lambda/binance-futures-collector"
  retention_in_days = 30
}

moved {
  from = aws_cloudwatch_log_group.lambda
  to   = aws_cloudwatch_log_group.lambda_collector
}


resource "aws_cloudwatch_log_group" "lambda_dispatcher" {
  name              = "/aws/lambda/binance-futures-dispatcher"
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