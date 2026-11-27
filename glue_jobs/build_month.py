"""AWS Glue job: the same monthly star-schema build, run as a serverless Glue Spark job.

Glue passes job parameters as --KEY value pairs; getResolvedOptions reads them. The transform code is
mdp/spark/job.py, shipped to Glue with --extra-py-files, so EMR and Glue run identical logic.

Job parameters: --LAKE --WAREHOUSE --MONTH --PRIMARY_KEY [--REVIEWS --ZONES --CATALOG_DB]
With "--enable-glue-datacatalog" set on the job, Spark's catalog is the Glue Data Catalog.
"""
import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext

from mdp.spark import job as star

REQUIRED = ["JOB_NAME", "LAKE", "WAREHOUSE", "MONTH", "PRIMARY_KEY"]
OPTIONAL = ["REVIEWS", "ZONES", "CATALOG_DB"]

args = getResolvedOptions(sys.argv, REQUIRED + [o for o in OPTIONAL if f"--{o}" in sys.argv])
glue = GlueContext(SparkContext.getOrCreate())
spark = glue.spark_session
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
spark.conf.set("spark.sql.session.timeZone", "UTC")
glue_job = Job(glue)
glue_job.init(args["JOB_NAME"], args)

result = star.run(spark, args["LAKE"], args["WAREHOUSE"], args["MONTH"], args["PRIMARY_KEY"].split(","),
                  reviews=args.get("REVIEWS"), zones=args.get("ZONES"), catalog_db=args.get("CATALOG_DB"))
print(result)
glue_job.commit()
