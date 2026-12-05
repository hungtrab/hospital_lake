"""Shared REST/S3FileIO session for the existing Spark 3.5 stack and Spark 4.0 hosts."""

from spark.common.config import SparkConfig

ICEBERG_VERSION = "1.10.1"
ICEBERG_PACKAGES = (
    f"org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:{ICEBERG_VERSION},"
    f"org.apache.iceberg:iceberg-aws-bundle:{ICEBERG_VERSION}"
)


def iceberg_packages(spark_version, version=None):
    if spark_version.startswith('4.0.'):
        runtime, version = '4.0_2.13', version or ICEBERG_VERSION
    elif spark_version.startswith('3.5.'):
        runtime, version = '3.5_2.12', version or '1.9.0'
    else:
        raise ValueError('Supported Spark versions: 3.5 and 4.0')
    return (f'org.apache.iceberg:iceberg-spark-runtime-{runtime}:{version},'
            f'org.apache.iceberg:iceberg-aws-bundle:{version}')


def create_spark_session(app_name, config=None, *, extra_packages=(), include_iceberg=True):
    import pyspark
    from pyspark import SparkConf
    from pyspark.sql import SparkSession

    config = config or SparkConfig.from_env()

    prefix = "spark.sql.catalog.iceberg"
    settings = {
        "spark.ui.enabled": "false",
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.ansi.enabled": "true",
        "spark.redaction.regex": "(?i)secret|password|token|access.?key",
        prefix: "org.apache.iceberg.spark.SparkCatalog",
        f"{prefix}.type": "rest",
        f"{prefix}.uri": config.catalog_uri,
        f"{prefix}.warehouse": config.warehouse,
        f"{prefix}.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        f"{prefix}.s3.endpoint": config.minio_endpoint,
        f"{prefix}.s3.path-style-access": "true",
        f"{prefix}.s3.access-key-id": config.minio_access_key,
        f"{prefix}.s3.secret-access-key": config.minio_secret_key,
        f"{prefix}.client.region": config.minio_region,
        # Hadoop S3A (image jar hadoop-aws) for non-table paths shared by every
        # node: streaming checkpoints and the batch landing zone on GKE.
        "spark.hadoop.fs.s3a.endpoint": config.minio_endpoint,
        "spark.hadoop.fs.s3a.endpoint.region": config.minio_region,
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.connection.ssl.enabled": str(config.minio_endpoint.startswith("https")).lower(),
        "spark.hadoop.fs.s3a.aws.credentials.provider": "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        "spark.hadoop.fs.s3a.access.key": config.minio_access_key,
        "spark.hadoop.fs.s3a.secret.key": config.minio_secret_key,
        # Iceberg table paths are s3://; Hadoop-side listing (remove_orphan_files)
        # needs that scheme to resolve to S3A as well. S3FileIO is unaffected.
        "spark.hadoop.fs.s3.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
    }
    if not include_iceberg:
        settings = {key: value for key, value in settings.items()
                    if key != "spark.sql.extensions" and not key.startswith(prefix)}
    # Preserve packages supplied by the existing Compose spark-submit jobs.
    packages = SparkConf().get("spark.jars.packages", "")
    if not packages and include_iceberg:
        packages = iceberg_packages(pyspark.__version__)
    package_list = [package.strip() for package in packages.split(",") if package.strip()]
    for package in extra_packages:
        if not package or not package.strip():
            raise ValueError("extra Spark packages must be non-empty coordinates")
        if package.strip() not in package_list:
            package_list.append(package.strip())
    settings["spark.jars.packages"] = ",".join(package_list)
    builder = SparkSession.builder.master(config.master).appName(app_name)
    for key, value in settings.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
