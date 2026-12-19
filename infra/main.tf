terraform {
  required_version = ">= 1.6"
  required_providers {
    aws     = { source = "hashicorp/aws", version = "~> 6.0" }
    archive = { source = "hashicorp/archive", version = "~> 2.4" }
  }
}

variable "region" {
  type    = string
  default = "us-east-1"
}
variable "env" {
  type    = string
  default = "dev"
}
variable "alert_email" {
  type        = string
  default     = ""
  description = "Optional: receives an email when a run fails"
}

provider "aws" {
  region = var.region
  default_tags { tags = { Project = "abc-motors", Environment = var.env } }
}

data "aws_caller_identity" "me" {}

locals {
  name    = "abc-motors-${var.env}"
  account = data.aws_caller_identity.me.account_id
  bucket  = "${local.name}-${local.account}"
  sfn_arn = "arn:aws:states:${var.region}:${local.account}:stateMachine:${local.name}-pipeline"
}

# ---------- Storage ----------
resource "aws_s3_bucket" "lake" {
  bucket        = local.bucket
  force_destroy = true # hackathon only: lets `tofu destroy` clean up
}
resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}
resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    apply_server_side_encryption_by_default { sse_algorithm = "AES256" }
  }
}
data "aws_iam_policy_document" "tls_only" {
  statement {
    effect    = "Deny"
    actions   = ["s3:*"]
    resources = [aws_s3_bucket.lake.arn, "${aws_s3_bucket.lake.arn}/*"]
    principals {
      type        = "*"
      identifiers = ["*"]
    }
    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }
}
resource "aws_s3_bucket_policy" "lake" {
  bucket     = aws_s3_bucket.lake.id
  policy     = data.aws_iam_policy_document.tls_only.json
  depends_on = [aws_s3_bucket_public_access_block.lake]
}
resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    id     = "raw-files-to-glacier"
    status = "Enabled"
    filter { prefix = "landing/" }
    transition {
      days          = 90
      storage_class = "GLACIER"
    }
  }
  rule {
    id     = "expire-query-results"
    status = "Enabled"
    filter { prefix = "athena-results/" }
    expiration { days = 7 }
  }
}

# ---------- Spark job on Fargate: Bronze -> Silver -> Gold -> reconciliation ----------
data "archive_file" "package" {
  type        = "zip"
  output_path = "${path.module}/build/abc_motors.zip"
  dynamic "source" {
    for_each = fileset("${path.module}/../abc_motors", "*.py")
    content {
      filename = "abc_motors/${source.value}"
      content  = file("${path.module}/../abc_motors/${source.value}")
    }
  }
}
resource "aws_s3_object" "package" {
  bucket = aws_s3_bucket.lake.id
  key    = "code/abc_motors-${data.archive_file.package.output_md5}.zip"
  source = data.archive_file.package.output_path
}
data "aws_iam_policy_document" "assume" {
  for_each = toset(["ecs-tasks", "lambda", "states"])
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["${each.key}.amazonaws.com"]
    }
  }
}

# What the job itself may do: read landing and code, read and write the four table layers.
resource "aws_iam_role" "job" {
  name               = "${local.name}-job"
  assume_role_policy = data.aws_iam_policy_document.assume["ecs-tasks"].json
}
data "aws_iam_policy_document" "job" {
  statement {
    sid       = "ListBucket"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [aws_s3_bucket.lake.arn]
  }
  statement {
    sid       = "ReadSourceAndCode"
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.lake.arn}/landing/*", "${aws_s3_bucket.lake.arn}/code/*"]
  }
  statement {
    sid     = "ReadWriteTables"
    actions = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"]
    resources = [for layer in ["bronze", "silver", "gold", "audit"] :
    "${aws_s3_bucket.lake.arn}/${layer}/*"]
  }
}
resource "aws_iam_role_policy" "job" {
  role   = aws_iam_role.job.id
  policy = data.aws_iam_policy_document.job.json
}

# What Fargate needs to start the container: only to write its logs.
resource "aws_iam_role" "launch" {
  name               = "${local.name}-launch"
  assume_role_policy = data.aws_iam_policy_document.assume["ecs-tasks"].json
}
data "aws_iam_policy_document" "launch" {
  statement {
    actions   = ["logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["${aws_cloudwatch_log_group.job.arn}:*"]
  }
}
resource "aws_iam_role_policy" "launch" {
  role   = aws_iam_role.launch.id
  policy = data.aws_iam_policy_document.launch.json
}

resource "aws_cloudwatch_log_group" "job" {
  name              = "/ecs/${local.name}-pipeline"
  retention_in_days = 14
}
# The job logs JSON, so CloudWatch can turn its summary line into metrics.
resource "aws_cloudwatch_log_metric_filter" "run" {
  for_each       = toset(["rows_ingested", "rows_quarantined", "facts_inserted", "facts_updated", "facts_deleted", "duration_seconds"])
  name           = each.key
  log_group_name = aws_cloudwatch_log_group.job.name
  pattern        = "{ $.event = \"run_succeeded\" }"
  metric_transformation {
    namespace = "ABCMotors/Pipeline"
    name      = each.key
    value     = "$.${each.key}"
  }
}

data "aws_vpc" "default" { default = true }
data "aws_subnets" "default" {
  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.default.id]
  }
}
resource "aws_security_group" "job" {
  name        = "${local.name}-job"
  description = "Spark job: HTTPS out, nothing in"
  vpc_id      = data.aws_vpc.default.id
  egress {
    description = "S3, CloudWatch, image and library downloads"
    from_port   = 443
    to_port     = 443
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_ecs_cluster" "main" { name = local.name }
resource "aws_ecs_task_definition" "pipeline" {
  family                   = "${local.name}-pipeline"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 4096
  memory                   = 8192
  task_role_arn            = aws_iam_role.job.arn
  execution_role_arn       = aws_iam_role.launch.arn
  container_definitions = jsonencode([{
    name       = "spark"
    image      = "public.ecr.aws/docker/library/spark:3.5.10-scala2.12-java17-python3-ubuntu"
    essential  = true
    entryPoint = ["bash", "-c"]
    command = [join(" ", [
      "printf '%s' \"$JOB_ENTRY\" > /tmp/job_entry.py && cd /tmp && exec /opt/spark/bin/spark-submit",
      "--master 'local[*]' --driver-memory 5g",
      "--packages io.delta:delta-spark_2.12:3.3.0,org.apache.hadoop:hadoop-aws:3.3.4",
      "--conf spark.jars.ivy=/tmp/ivy",
      "--conf spark.ui.enabled=false",
      "--conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension",
      "--conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog",
      "--conf spark.hadoop.fs.s3a.endpoint.region=${var.region}",
      "/tmp/job_entry.py",
    ])]
    environment = [
      { name = "JOB_ENTRY", value = file("${path.module}/../scripts/job_entry.py") },
      { name = "CODE_ZIP", value = "s3a://${aws_s3_bucket.lake.id}/${aws_s3_object.package.key}" },
      { name = "DATA_ROOT", value = "s3a://${aws_s3_bucket.lake.id}" },
    ]
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        awslogs-group         = aws_cloudwatch_log_group.job.name
        awslogs-region        = var.region
        awslogs-stream-prefix = "run"
      }
    }
  }])
}

# ---------- Orchestration and alerts ----------
resource "aws_sns_topic" "alerts" { name = "${local.name}-alerts" }
resource "aws_sns_topic_subscription" "email" {
  count     = var.alert_email == "" ? 0 : 1
  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}

resource "aws_iam_role" "states" {
  name               = "${local.name}-states"
  assume_role_policy = data.aws_iam_policy_document.assume["states"].json
}
data "aws_iam_policy_document" "states" {
  statement {
    actions   = ["ecs:RunTask"]
    resources = ["${aws_ecs_task_definition.pipeline.arn_without_revision}:*"]
  }
  statement {
    actions   = ["ecs:StopTask", "ecs:DescribeTasks"]
    resources = ["arn:aws:ecs:${var.region}:${local.account}:task/${local.name}/*"]
  }
  statement {
    actions   = ["iam:PassRole"]
    resources = [aws_iam_role.job.arn, aws_iam_role.launch.arn]
  }
  statement { # how Step Functions hears that the task has finished
    actions   = ["events:PutTargets", "events:PutRule", "events:DescribeRule"]
    resources = ["arn:aws:events:${var.region}:${local.account}:rule/StepFunctionsGetEventsForECSTaskRule"]
  }
  statement {
    actions   = ["states:ListExecutions"]
    resources = [local.sfn_arn]
  }
  statement {
    actions   = ["sns:Publish"]
    resources = [aws_sns_topic.alerts.arn]
  }
}
resource "aws_iam_role_policy" "states" {
  role   = aws_iam_role.states.id
  policy = data.aws_iam_policy_document.states.json
}
resource "aws_sfn_state_machine" "pipeline" {
  name     = "${local.name}-pipeline"
  role_arn = aws_iam_role.states.arn
  definition = jsonencode({
    # One batch at a time: two runs writing the same Delta tables on S3 could corrupt them.
    StartAt = "WaitForTurn"
    States = {
      WaitForTurn = { Type = "Wait", Seconds = 5, Next = "FindOldestRun" }
      FindOldestRun = {
        Type       = "Task"
        Resource   = "arn:aws:states:::aws-sdk:sfn:listExecutions"
        Parameters = { "StateMachineArn.$" = "$$.StateMachine.Id", StatusFilter = "RUNNING" }
        ResultSelector = {
          "oldest.$" = "States.ArrayGetItem($.Executions[*].ExecutionArn, States.MathAdd(States.ArrayLength($.Executions[*].ExecutionArn), -1))"
        }
        ResultPath = "$.queue"
        Catch      = [{ ErrorEquals = ["States.ALL"], ResultPath = "$.error", Next = "NotifyFailure" }]
        Next       = "IsItMyTurn"
      }
      IsItMyTurn = {
        Type    = "Choice"
        Choices = [{ Variable = "$.queue.oldest", StringEqualsPath = "$$.Execution.Id", Next = "RunPipeline" }]
        Default = "Queued"
      }
      Queued = { Type = "Wait", Seconds = 20, Next = "FindOldestRun" }
      RunPipeline = {
        Type     = "Task"
        Resource = "arn:aws:states:::ecs:runTask.sync"
        Parameters = {
          LaunchType     = "FARGATE"
          Cluster        = aws_ecs_cluster.main.arn
          TaskDefinition = aws_ecs_task_definition.pipeline.arn
          NetworkConfiguration = { AwsvpcConfiguration = {
            Subnets        = data.aws_subnets.default.ids
            SecurityGroups = [aws_security_group.job.id]
            AssignPublicIp = "ENABLED" # outbound only; avoids paying for a NAT gateway
          } }
          Overrides = { ContainerOverrides = [{
            Name        = "spark"
            Environment = [{ Name = "BATCH_ID", "Value.$" = "$.batch_id" }]
          }] }
        }
        TimeoutSeconds = 1200
        ResultPath     = "$.task"
        # One more try. Safe, because every load is idempotent
        Retry = [{ ErrorEquals = ["States.TaskFailed"], IntervalSeconds = 20, MaxAttempts = 1, BackoffRate = 2 }]
        Catch = [{ ErrorEquals = ["States.ALL"], ResultPath = "$.error", Next = "NotifyFailure" }]
        Next  = "Succeeded"
      }
      NotifyFailure = {
        Type     = "Task"
        Resource = "arn:aws:states:::sns:publish"
        Parameters = {
          TopicArn    = aws_sns_topic.alerts.arn
          Subject     = "ABC Motors pipeline failed"
          "Message.$" = "States.Format('Batch {} failed: {}', $.batch_id, $.error.Cause)"
        }
        Next = "Failed"
      }
      Failed    = { Type = "Fail", Error = "PipelineFailed" }
      Succeeded = { Type = "Succeed" }
    }
  })
  depends_on = [aws_iam_role_policy.states, aws_iam_role_policy.job, aws_iam_role_policy.launch]
}

# ---------- Trigger: landing/<batch>/_READY -> Lambda -> Step Functions ----------
data "archive_file" "lambda" {
  type        = "zip"
  source_file = "${path.module}/../lambda/trigger.py"
  output_path = "${path.module}/build/trigger.zip"
}
resource "aws_iam_role" "lambda" {
  name               = "${local.name}-trigger"
  assume_role_policy = data.aws_iam_policy_document.assume["lambda"].json
}
resource "aws_cloudwatch_log_group" "lambda" {
  name              = "/aws/lambda/${local.name}-trigger"
  retention_in_days = 14
}
data "aws_iam_policy_document" "lambda" {
  statement {
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.lake.arn]
    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["landing/*"]
    }
  }
  statement {
    actions   = ["states:StartExecution"]
    resources = [aws_sfn_state_machine.pipeline.arn]
  }
  statement {
    actions   = ["logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["${aws_cloudwatch_log_group.lambda.arn}:*"]
  }
}
resource "aws_iam_role_policy" "lambda" {
  role   = aws_iam_role.lambda.id
  policy = data.aws_iam_policy_document.lambda.json
}
resource "aws_lambda_function" "trigger" {
  function_name    = "${local.name}-trigger"
  role             = aws_iam_role.lambda.arn
  runtime          = "python3.13"
  handler          = "trigger.handler"
  filename         = data.archive_file.lambda.output_path
  source_code_hash = data.archive_file.lambda.output_base64sha256
  timeout          = 30
  environment { variables = { STATE_MACHINE_ARN = aws_sfn_state_machine.pipeline.arn } }
  depends_on = [aws_cloudwatch_log_group.lambda]
}
resource "aws_lambda_permission" "s3" {
  action         = "lambda:InvokeFunction"
  function_name  = aws_lambda_function.trigger.function_name
  principal      = "s3.amazonaws.com"
  source_arn     = aws_s3_bucket.lake.arn
  source_account = local.account
}
resource "aws_s3_bucket_notification" "landing" {
  bucket = aws_s3_bucket.lake.id
  lambda_function {
    lambda_function_arn = aws_lambda_function.trigger.arn
    events              = ["s3:ObjectCreated:*"]
    filter_prefix       = "landing/"
    filter_suffix       = "_READY"
  }
  depends_on = [aws_lambda_permission.s3, aws_iam_role_policy.lambda]
}

# ---------- SQL ----------
resource "aws_glue_catalog_database" "gold" { name = replace(local.name, "-", "_") }
resource "aws_athena_workgroup" "main" {
  name          = local.name
  force_destroy = true
  configuration {
    enforce_workgroup_configuration = true
    bytes_scanned_cutoff_per_query  = 1073741824 # 1 GB: stops a runaway query
    engine_version { selected_engine_version = "Athena engine version 3" }
    result_configuration {
      output_location = "s3://${aws_s3_bucket.lake.id}/athena-results/"
      encryption_configuration { encryption_option = "SSE_S3" }
    }
  }
}

output "region" { value = var.region }
output "bucket" { value = aws_s3_bucket.lake.id }
output "state_machine_arn" { value = aws_sfn_state_machine.pipeline.arn }
output "database" { value = aws_glue_catalog_database.gold.name }
output "workgroup" { value = aws_athena_workgroup.main.name }
