# ─── Dispatcher: EventBridge (daily) -> dispatcher -> one SQS message per symbol ───
resource "aws_lambda_permission" "allow_eventbridge_dispatcher" {
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.dispatcher.function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.dispatcher_daily.arn
  statement_id  = "AllowExecutionFromEventBridge"
}

# EventBridge invokes asynchronously, so these retries and the on_failure email apply
# to the dispatcher. (They never applied to SQS-triggered invocations of the collector.)
resource "aws_lambda_function_event_invoke_config" "dispatcher" {
  function_name          = aws_lambda_function.dispatcher.function_name
  maximum_retry_attempts = 2
  depends_on             = [aws_iam_role_policy.dispatcher_sns_destination]
  destination_config {
    on_failure {
      destination = aws_sns_topic.lambda_error_notification.arn
    }
  }
}

resource "aws_lambda_function" "dispatcher" {
  architectures    = ["x86_64"]
  filename         = data.archive_file.lambda.output_path # same zip as the collector
  function_name    = "binance-futures-dispatcher"
  handler          = "lambda_dispatcher.lambda_handler"
  layers           = var.lambda_layers # utils.py imports pandas and requests
  memory_size      = 256
  package_type     = "Zip"
  role             = aws_iam_role.dispatcher_exec.arn
  runtime          = "python3.14"
  source_code_hash = data.archive_file.lambda.output_base64sha256
  timeout          = 60 # one exchangeInfo call + send_message_batch calls of 10
  environment {
    variables = {
      QUEUE_URL = aws_sqs_queue.symbols.url
    }
  }
  logging_config {
    log_format = "Text"
    log_group  = aws_cloudwatch_log_group.lambda_logs["/aws/lambda/binance-futures-dispatcher"].name
  }
}

# ─── Collector (worker): SQS -> one invocation per symbol ───
resource "aws_lambda_event_source_mapping" "symbols" {
  event_source_arn = aws_sqs_queue.symbols.arn
  function_name    = aws_lambda_function.collector.arn
  batch_size       = 1 # the handler reads only Records[0]
  depends_on       = [aws_iam_role_policy.collector_sqs_consume]

  scaling_config {
    maximum_concurrency = 10
  }
}

resource "aws_lambda_function" "collector" {
  architectures    = ["x86_64"]
  filename         = data.archive_file.lambda.output_path
  function_name    = "binance-futures-collector"
  handler          = "lambda_collector.lambda_handler"
  layers           = var.lambda_layers
  memory_size      = 512
  package_type     = "Zip"
  role             = aws_iam_role.collector_exec.arn
  runtime          = "python3.14"
  source_code_hash = data.archive_file.lambda.output_base64sha256
  skip_destroy     = false
  tags             = {}
  timeout          = 600
  environment {
    variables = {
      PERIOD          = var.period
      LOOKBACK_WINDOW = var.lookback_window
      S3_BUCKET       = var.s3_bucket
      S3_PREFIX       = var.s3_prefix
    }
  }
  ephemeral_storage {
    size = 512
  }
  logging_config {
    log_format = "Text"
    log_group  = aws_cloudwatch_log_group.lambda_logs["/aws/lambda/binance-futures-collector"].name
  }
  tracing_config {
    mode = "PassThrough"
  }
}

# ─── DBT: EventBridge (daily) -> lambda_dbt -> run container -> run athena ───
resource "aws_lambda_permission" "allow_eventbridge_dbt" {
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.dbt.function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.dbt_daily.arn
  statement_id  = "AllowExecutionFromEventBridge"
}

resource "aws_lambda_function" "dbt" {
  function_name = "binance-futures-dbt"
  package_type  = "Image"
  image_uri     = "${aws_ecr_repository.binance_futures_dbt.repository_url}:${var.dbt_image_tag}"
  architectures = ["x86_64"]
  role          = aws_iam_role.binance-futures-dbt-role.arn
  memory_size   = 1024
  timeout       = 900

  environment {
    variables = {
      DBT_REGION    = var.aws_region
      DBT_S3_BUCKET = var.s3_bucket
    }
  }

  logging_config {
    log_format = "Text"
    log_group  = aws_cloudwatch_log_group.lambda_logs["/aws/lambda/binance-futures-dbt"].name
  }
}