# ─── Data bucket ─────────────────────────────────────────────────────────────
# Holds the Parquet datasets and watermarks (var.s3_prefix) and the Athena query
# results (athena_result/). Created by hand, then imported into Terraform.
#
# Two guards against deleting the data:
# - prevent_destroy: a plan that would destroy or replace the bucket fails.
# - force_destroy is not set (default false): AWS refuses to delete a bucket that
#   still has objects in it.
#
# Encryption (SSE-S3) and object ownership (ACLs disabled) are the AWS defaults,
# so they are not declared here.

resource "aws_s3_bucket" "data" {
  bucket = var.s3_bucket

  lifecycle {
    prevent_destroy = true
  }
}

# Keeps the previous copy of every rewritten file, so a bad write can be undone
resource "aws_s3_bucket_versioning" "data" {
  bucket = aws_s3_bucket.data.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_public_access_block" "data" {
  bucket = aws_s3_bucket.data.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# ─── Lifecycle rule ──────────────────────────────────────────────────────────
# The collector rewrites every live symbol's current-year Parquet files every day
# (and the backfill rewrites files too), so with versioning each rewrite keeps the
# previous copy as a "noncurrent version". Without a rule, those old copies are
# kept forever and storage grows every day. Keep them for 30 days only.
#
# NOTE: this resource replaces the bucket's WHOLE lifecycle configuration. Any rule
# added later, for this or another prefix, must be added here too.
#
# Expiry is permanent: old copies older than 30 days are deleted for good.

resource "aws_s3_bucket_lifecycle_configuration" "data" {
  bucket = aws_s3_bucket.data.id

  rule {
    id     = "expire-old-versions-${var.s3_prefix}"
    status = "Enabled"

    # Only this project's prefix (datasets, _watermark/, _code/). Other prefixes
    # in the bucket are left alone.
    filter {
      prefix = "${var.s3_prefix}/"
    }

    # Delete an old copy 30 days after it was replaced
    noncurrent_version_expiration {
      noncurrent_days = 30
    }

    # Remove delete markers that no longer hide any version
    expiration {
      expired_object_delete_marker = true
    }

    # Clean up uploads that were started but never finished
    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }
  }

  rule {
    id     = "expire-athena-results"
    status = "Enabled"

    filter {
      prefix = "athena_result/"
    }

    # Delete query result 30 days after it was created.
    expiration {
      days = 30
    }

    # Expiry only hides the file behind a delete marker; delete the hidden copy 1 day later
    noncurrent_version_expiration {
      noncurrent_days = 1
    }

    # Clean up uploads that were started but never finished
    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }
  }
}
