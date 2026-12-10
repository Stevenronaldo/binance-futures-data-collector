data "archive_file" "lambda" {
  type        = "zip"
  output_path = "${path.module}/build/lambda_function.zip"

  source {
    content  = file("${path.module}/../src/lambda_collector.py")
    filename = "lambda_collector.py"
  }

  source {
    content  = file("${path.module}/../src/utils.py")
    filename = "utils.py"
  }

  source {
    content  = file("${path.module}/../src/endpoints.py")
    filename = "endpoints.py"
  }

  source {
    content  = file("${path.module}/../src/lambda_dispatcher.py")
    filename = "lambda_dispatcher.py"
  }
}

data "aws_caller_identity" "current" {}