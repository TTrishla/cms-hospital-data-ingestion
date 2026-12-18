# ---------------------------------------------------------------- storage
resource "aws_s3_bucket" "b" {
  for_each      = local.buckets
  bucket        = each.value
  force_destroy = true # learning project: lets terraform destroy empty the buckets
}

resource "aws_s3_bucket_public_access_block" "b" {
  for_each                = aws_s3_bucket.b
  bucket                  = each.value.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# Bronze is the raw record: keep old versions if a file is overwritten.
resource "aws_s3_bucket_versioning" "bronze" {
  bucket = aws_s3_bucket.b["bronze"].id
  versioning_configuration { status = "Enabled" }
}

# Run lock shared by Lambda and the Glue full refresh (Lesson 1).
resource "aws_dynamodb_table" "lock" {
  name         = "${local.name}-pipeline-lock"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "lock_id"
  attribute {
    name = "lock_id"
    type = "S"
  }
}

# ---------------------------------------------------------------- alerts
resource "aws_sns_topic" "alerts" {
  name = "${local.name}-alerts"
}

resource "aws_sns_topic_subscription" "email" {
  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}

# A failed run's event lands here, so you can see and replay it.
resource "aws_sqs_queue" "dlq" {
  name                      = "${local.name}-ingest-dlq"
  message_retention_seconds = 1209600 # 14 days
}

# ---------------------------------------------------------------- Lambda
resource "aws_iam_role" "lambda" {
  name = "${local.name}-ingest-lambda"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = "sts:AssumeRole",
    Principal = { Service = "lambda.amazonaws.com" } }]
  })
}

resource "aws_iam_role_policy_attachment" "lambda_logs" {
  role       = aws_iam_role.lambda.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

# Least privilege: only the bronze bucket, the lock table, the topic and the DLQ.
resource "aws_iam_role_policy" "lambda" {
  role = aws_iam_role.lambda.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Effect = "Allow", Action = ["s3:GetObject", "s3:PutObject"],
      Resource = "${aws_s3_bucket.b["bronze"].arn}/*" },
      { Effect = "Allow", Action = "s3:ListBucket", Resource = aws_s3_bucket.b["bronze"].arn },
      { Effect = "Allow", Action = ["dynamodb:PutItem", "dynamodb:DeleteItem"],
      Resource = aws_dynamodb_table.lock.arn },
      { Effect = "Allow", Action = "sns:Publish", Resource = aws_sns_topic.alerts.arn },
      { Effect = "Allow", Action = "sqs:SendMessage", Resource = aws_sqs_queue.dlq.arn },
    ]
  })
}

resource "aws_cloudwatch_log_group" "lambda" {
  name              = "/aws/lambda/${local.name}-ingest"
  retention_in_days = 14
}

resource "aws_lambda_function" "ingest" {
  function_name    = "${local.name}-ingest"
  role             = aws_iam_role.lambda.arn
  runtime          = "python3.12"
  handler          = "lambda_function.handler"
  filename         = "${path.module}/../build/lambda.zip"
  source_code_hash = filebase64sha256("${path.module}/../build/lambda.zip")
  timeout          = var.lambda_timeout
  memory_size      = 1024
  ephemeral_storage {
    size = 4096 # MB of /tmp. The largest CMS file is about 173 MB, and it is briefly on disk twice.
  }
  environment {
    variables = {
      BRONZE_BUCKET   = aws_s3_bucket.b["bronze"].id
      LOCK_TABLE      = aws_dynamodb_table.lock.name
      ALERT_TOPIC_ARN = aws_sns_topic.alerts.arn
      WORK_DIR        = "/tmp/cms"
    }
  }
  depends_on = [aws_cloudwatch_log_group.lambda, aws_iam_role_policy_attachment.lambda_logs]
}

# Scheduler calls Lambda asynchronously. No automatic retry of a 15-minute job:
# a failure goes to the DLQ and the alarm emails you instead.
resource "aws_lambda_function_event_invoke_config" "ingest" {
  function_name          = aws_lambda_function.ingest.function_name
  maximum_retry_attempts = 0
  destination_config {
    on_failure { destination = aws_sqs_queue.dlq.arn }
  }
}

# ---------------------------------------------------------------- schedule
resource "aws_iam_role" "scheduler" {
  name = "${local.name}-scheduler"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = "sts:AssumeRole",
    Principal = { Service = "scheduler.amazonaws.com" } }]
  })
}

resource "aws_iam_role_policy" "scheduler" {
  role = aws_iam_role.scheduler.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = "lambda:InvokeFunction",
    Resource = aws_lambda_function.ingest.arn }]
  })
}

resource "aws_scheduler_schedule" "daily" {
  name                         = "${local.name}-daily-ingest"
  schedule_expression          = "cron(0 6 * * ? *)"
  schedule_expression_timezone = "America/New_York"
  flexible_time_window { mode = "OFF" }
  target {
    arn      = aws_lambda_function.ingest.arn
    role_arn = aws_iam_role.scheduler.arn
    input    = jsonencode({})
  }
}

# ---------------------------------------------------------------- alarm
resource "aws_cloudwatch_metric_alarm" "ingest_errors" {
  alarm_name          = "${local.name}-ingest-errors"
  alarm_description   = "The daily ingest Lambda failed or timed out"
  namespace           = "AWS/Lambda"
  metric_name         = "Errors"
  dimensions          = { FunctionName = aws_lambda_function.ingest.function_name }
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = [aws_sns_topic.alerts.arn]
}

output "bronze_bucket" { value = aws_s3_bucket.b["bronze"].id }
output "silver_bucket" { value = aws_s3_bucket.b["silver"].id }
output "artifacts_bucket" { value = aws_s3_bucket.b["artifacts"].id }
output "function_name" { value = aws_lambda_function.ingest.function_name }
