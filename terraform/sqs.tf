resource "aws_sqs_queue" "symbols_dlq" {
  name                      = "binance-futures-symbols-dlq"
  message_retention_seconds = 1209600 #14 days
}

resource "aws_sqs_queue" "symbols" {
  name                       = "binance-futures-symbols"
  visibility_timeout_seconds = aws_lambda_function.collector.timeout * 6
  message_retention_seconds  = 86400 #1 day

  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.symbols_dlq.arn
    maxReceiveCount     = 3
  })
}