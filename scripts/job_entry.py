"""Starts one batch inside the Fargate container.

The container is the public Apache Spark image. Our code is fetched from S3 once Spark is up,
so there is no image of our own to build or keep patched.
"""
import os
import sys

from pyspark.sql import SparkSession

SparkSession.builder.getOrCreate().sparkContext.addPyFile(os.environ["CODE_ZIP"])
sys.argv = ["job", "--data_root", os.environ["DATA_ROOT"], "--batch_id", os.environ["BATCH_ID"]]

from abc_motors.main import main  # noqa: E402

main()
