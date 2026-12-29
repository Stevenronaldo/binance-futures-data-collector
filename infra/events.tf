resource "aws_cloudwatch_event_target" "lambda" {
  arn            = aws_lambda_function.dispatcher.arn
  event_bus_name = "default"
  force_destroy  = false
  rule           = aws_cloudwatch_event_rule.dispatcher_daily.name
  target_id      = "binance-futures-dispatcher"
}

resource "aws_cloudwatch_event_rule" "dispatcher_daily" {
  event_bus_name      = "default"
  force_destroy       = false
  name                = "binance-futures-dispatcher-daily"
  schedule_expression = "cron(5 0 * * ? *)"
  state               = "ENABLED"
  tags                = {}
}

resource "aws_cloudwatch_event_target" "dbt" {
  arn            = aws_lambda_function.dbt.arn
  event_bus_name = "default"
  force_destroy  = false
  rule           = aws_cloudwatch_event_rule.dbt_daily.name
  target_id      = "binance-futures-dbt"
}

resource "aws_cloudwatch_event_rule" "dbt_daily" {
  event_bus_name      = "default"
  force_destroy       = false
  name                = "binance-futures-dbt-daily"
  schedule_expression = "cron(20 0 * * ? *)"
  state               = "DISABLED"
  tags                = {}
}