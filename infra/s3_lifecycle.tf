# ─── Lifecycle rule for the data bucket ──────────────────────────────────────
# The bucket has versioning enabled. The collector rewrites every symbol's
# current-year Parquet files every day (and the backfill rewrites files too), so
# each rewrite keeps the previous copy as a "noncurrent version". Without a rule,
# those old copies are kept forever and storage grows every day.
#
# Keep versioning (a bad write can be undone by restoring an old copy), but only
# for 30 days.
#
# The bucket itself is not managed by Terraform; this attaches a lifecycle
# configuration to it by name. NOTE: this resource replaces the bucket's WHOLE
# lifecycle configuration. There was none when this file was added (2026-12-12).
# Any rule added later, for this or another prefix, must be added here too.
#
# Expiry is permanent: old copies older than 30 days are deleted for good.

resource "aws_s3_bucket_lifecycle_configuration" "data" {
  bucket = var.s3_bucket

  rule {
    id     = "expire-old-versions-${var.s3_prefix}"
    status = "Enabled"

    # Only this project's prefix (datasets, _watermark/, _code/). Other prefixes
    # in the bucket, if any, are left alone.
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
}
