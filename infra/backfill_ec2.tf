# ─── Temporary EC2 instance for scripts/backfill_derivatives.py ──────────────
# The full backfill runs for hours to days, longer than CloudShell (20-30 min idle
# timeout, 12 h max) or one Lambda run (15 min) allow. Your PC cannot reach Binance.
#
# Turned on and off with var.backfill_instance. Set it in terraform.tfvars, not with
# -var on the command line: a later plain `terraform apply` would read the default
# (false) and delete the instance in the middle of a backfill.
#   terraform.tfvars: backfill_instance = true   -> apply creates it
#   remove that line (default false)             -> apply deletes all of it
#
# No SSH key and no inbound port: connect with Session Manager
# (EC2 console -> instance -> Connect -> Session Manager).

locals {
  backfill_count = var.backfill_instance ? 1 : 0
}

# Latest Amazon Linux 2023 image, from AWS's public SSM parameter
data "aws_ssm_parameter" "al2023_ami" {
  count = local.backfill_count
  name  = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64"
}

data "aws_vpc" "default" {
  count   = local.backfill_count
  default = true
}

# ─── IAM: what the script needs, and nothing else ───
resource "aws_iam_role" "backfill" {
  count       = local.backfill_count
  name        = "binance-futures-backfill-role"
  description = "Role for the temporary EC2 instance running scripts/backfill_derivatives.py."
  assume_role_policy = jsonencode({
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "ec2.amazonaws.com" }
    }]
    Version = "2012-10-17"
  })
}

resource "aws_iam_role_policy" "backfill" {
  count = local.backfill_count
  name  = "binance-futures-backfill-s3-lambda-read"
  role  = aws_iam_role.backfill[0].name
  policy = jsonencode({
    Statement = [{
      # Read and write the datasets; also _code/ (the uploaded script and the log)
      Action   = ["s3:GetObject", "s3:PutObject"]
      Effect   = "Allow"
      Resource = "arn:aws:s3:::${var.s3_bucket}/${var.s3_prefix}/*"
      }, {
      # list_objects_v2 in get_oldest_S3_file
      Action   = "s3:ListBucket"
      Effect   = "Allow"
      Resource = "arn:aws:s3:::${var.s3_bucket}"
      }, {
      # get_variables reads S3_BUCKET, S3_PREFIX and PERIOD from the collector
      Action   = "lambda:GetFunctionConfiguration"
      Effect   = "Allow"
      Resource = aws_lambda_function.collector.arn
    }]
    Version = "2012-10-17"
  })
}

# Lets Session Manager connect to the instance (replaces SSH)
resource "aws_iam_role_policy_attachment" "backfill_ssm" {
  count      = local.backfill_count
  role       = aws_iam_role.backfill[0].name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

# EC2 attaches a role through an instance profile, not directly
resource "aws_iam_instance_profile" "backfill" {
  count = local.backfill_count
  name  = "binance-futures-backfill-profile"
  role  = aws_iam_role.backfill[0].name
}

# ─── Network: outbound only ───
resource "aws_security_group" "backfill" {
  count       = local.backfill_count
  name        = "binance-futures-backfill"
  description = "Backfill instance: no inbound, all outbound (Binance, S3, SSM)"
  vpc_id      = data.aws_vpc.default[0].id

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

# ─── Instance ───
resource "aws_instance" "backfill" {
  count                       = local.backfill_count
  ami                         = data.aws_ssm_parameter.al2023_ami[0].insecure_value
  instance_type               = var.backfill_instance_type
  iam_instance_profile        = aws_iam_instance_profile.backfill[0].name
  vpc_security_group_ids      = [aws_security_group.backfill[0].id]
  associate_public_ip_address = true # outbound internet without a NAT gateway

  # "stop", not "terminate": a terminate would delete the instance behind
  # Terraform's back, and the next apply would create a new one.
  instance_initiated_shutdown_behavior = "stop"

  root_block_device {
    volume_size = 20
    volume_type = "gp3"
    encrypted   = true
  }

  metadata_options {
    http_tokens = "required" # IMDSv2 only
  }

  tags = {
    Name = "binance-futures-backfill"
  }

  lifecycle {
    # AWS publishes a new AMI every few weeks. Without this, a later plan would
    # replace (delete and recreate) the instance in the middle of a backfill.
    ignore_changes = [ami]
  }
}

output "backfill_instance_id" {
  description = "Connect: EC2 console -> this instance -> Connect -> Session Manager"
  value       = one(aws_instance.backfill[*].id)
}
