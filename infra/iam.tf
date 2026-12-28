resource "aws_iam_policy" "lambda_logs" {
  name = "binance-futures-lambda-logs"
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Action = ["logs:CreateLogStream", "logs:PutLogEvents"]
      Resource = [
        for g in aws_cloudwatch_log_group.lambda_logs : "${g.arn}:*"
      ]
    }]
  })
}

# ─── Lambda log execution role ───
resource "aws_iam_role_policy_attachment" "lambda_logs_execution" {
  for_each = toset([
    aws_iam_role.collector_exec.name,
    aws_iam_role.dispatcher_exec.name,
    aws_iam_role.binance-futures-dbt-role.name
  ])

  role       = each.value
  policy_arn = aws_iam_policy.lambda_logs.arn
}

# ─── Collector: consume the symbols queue (needed by the SQS trigger) ───
resource "aws_iam_role" "collector_exec" {
  assume_role_policy = jsonencode({
    Statement = [{
      Action = "sts:AssumeRole"
      Effect = "Allow"
      Principal = {
        Service = "lambda.amazonaws.com"
      }
    }]
    Version = "2012-10-17"
  })
  description           = "Execution role for the Binance futures collector Lambda."
  force_detach_policies = false
  max_session_duration  = 3600
  name                  = "binance-futures-collector-role"
  path                  = "/"
  tags                  = {}
}

resource "aws_iam_role_policy" "collector_sqs_consume" {
  name = "binance-futures-collector-sqs-consume"
  role = aws_iam_role.collector_exec.name
  policy = jsonencode({
    Statement = [{
      Action   = ["sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:GetQueueAttributes"]
      Effect   = "Allow"
      Resource = aws_sqs_queue.symbols.arn
    }]
    Version = "2012-10-17"
  })
}

resource "aws_iam_role_policy" "s3_access" {
  name = "binance-futures-collector-s3"
  role = aws_iam_role.collector_exec.name
  policy = jsonencode({
    Statement = [{
      Action   = ["s3:GetObject", "s3:PutObject"]
      Effect   = "Allow"
      Resource = "arn:aws:s3:::${var.s3_bucket}/${var.s3_prefix}/*"
      }, {
      Action   = "s3:ListBucket"
      Effect   = "Allow"
      Resource = "arn:aws:s3:::${var.s3_bucket}"
    }]
    Version = "2012-10-17"
  })
}

# ─── Dispatcher: own role, only what it needs ───
resource "aws_iam_role" "dispatcher_exec" {
  name        = "binance-futures-dispatcher-role"
  description = "Execution role for the Binance futures dispatcher Lambda."
  assume_role_policy = jsonencode({
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
    }]
    Version = "2012-10-17"
  })
}

resource "aws_iam_role_policy" "dispatcher_sns_destination" {
  name = "binance-futures-dispatcher-sns-publish"
  role = aws_iam_role.dispatcher_exec.name
  policy = jsonencode({
    Statement = [{
      Action   = "sns:Publish"
      Effect   = "Allow"
      Resource = aws_sns_topic.lambda_error_notification.arn
    }]
    Version = "2012-10-17"
  })
}

resource "aws_iam_role_policy" "dispatcher_sqs_send" {
  name = "binance-futures-dispatcher-sqs-send"
  role = aws_iam_role.dispatcher_exec.name
  policy = jsonencode({
    Statement = [{
      Action   = "sqs:SendMessage" # also covers send_message_batch
      Effect   = "Allow"
      Resource = aws_sqs_queue.symbols.arn
    }]
    Version = "2012-10-17"
  })
}


# ─── DBT: own role, only what it needs ───
locals {
  account_id    = data.aws_caller_identity.current.account_id
  glue_prefix   = "arn:aws:glue:${var.aws_region}:${local.account_id}"
  bucket_arn    = "arn:aws:s3:::${var.s3_bucket}"
  workgroup_arn = "arn:aws:athena:${var.aws_region}:${local.account_id}:workgroup/primary"
}

resource "aws_iam_policy" "dbt_access" {
  name = "binance-futures-dbt-access"
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "RunAthenaQueries"
        Effect = "Allow"
        Action = [
          "athena:StartQueryExecution",
          "athena:GetQueryExecution",
          "athena:GetQueryResults",
          "athena:StopQueryExecution",
          "athena:GetWorkGroup",
        ]
        Resource = local.workgroup_arn
      },
      {
        Sid    = "ReadGlueCatalog"
        Effect = "Allow"
        Action = [
          "glue:GetDatabase",
          "glue:GetDatabases",
          "glue:GetTable",
          "glue:GetTables",
          "glue:GetPartition",
          "glue:GetPartitions",
        ]
        Resource = [
          "${local.glue_prefix}:catalog",
          "${local.glue_prefix}:database/binance_futures",
          "${local.glue_prefix}:table/binance_futures/*",
          "${local.glue_prefix}:database/binance_futures_dbt",
          "${local.glue_prefix}:table/binance_futures_dbt/*",
        ]
      },
      {
        Sid    = "ManageDbtTables"
        Effect = "Allow"
        Action = [
          "glue:CreateTable",
          "glue:UpdateTable",
          "glue:DeleteTable",
          "glue:GetTableVersions",
        ]
        Resource = [
          "${local.glue_prefix}:catalog",
          "${local.glue_prefix}:database/binance_futures_dbt",
          "${local.glue_prefix}:table/binance_futures_dbt/*",
        ]
      },
      {
        Sid      = "ReadRawData"
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = "${local.bucket_arn}/${var.s3_prefix}/*"
      },
      {
        Sid    = "WriteDbtAndQueryResults"
        Effect = "Allow"
        Action = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
        Resource = [
          "${local.bucket_arn}/athena_result/*",
          "${local.bucket_arn}/dbt/*",
        ]
      },
      {
        Sid      = "ListBucket"
        Effect   = "Allow"
        Action   = ["s3:ListBucket", "s3:GetBucketLocation"]
        Resource = local.bucket_arn
      },
    ]
  })
}

resource "aws_iam_role" "binance-futures-dbt-role" {
  assume_role_policy = jsonencode({
    Statement = [{
      Action = "sts:AssumeRole"
      Effect = "Allow"
      Principal = {
        Service = "lambda.amazonaws.com"
      }
    }]
    Version = "2012-10-17"
  })
  description           = "Execution role for the Binance futures DBT Lambda."
  force_detach_policies = false
  max_session_duration  = 3600
  name                  = "binance-futures-dbt-role"
  path                  = "/"
  tags                  = {}
}

resource "aws_iam_role_policy_attachment" "dbt_role" {
  role       = aws_iam_role.binance-futures-dbt-role.name
  policy_arn = aws_iam_policy.dbt_access.arn
}

moved {
  from = aws_cloudwatch_log_group.lambda_collector
  to   = aws_cloudwatch_log_group.lambda_logs["/aws/lambda/binance-futures-collector"]
}

moved {
  from = aws_cloudwatch_log_group.lambda_dispatcher
  to   = aws_cloudwatch_log_group.lambda_logs["/aws/lambda/binance-futures-dispatcher"]
}