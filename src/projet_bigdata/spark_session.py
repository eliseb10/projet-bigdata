"""SparkSession du projet, branchée sur le stockage objet S3 d'Onyxia.

Reprend la configuration S3A du module 07 (lab-pyspark-silver.md, § SparkSession with S3 access) :
credentials STS temporaires injectés par Onyxia, d'où `TemporaryAWSCredentialsProvider`.
"""

import os
import sys

from pyspark.sql import SparkSession

REQUIRED_ENV = ("KUBERNETES_NAMESPACE", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_S3_ENDPOINT")
PROJECT_PREFIX = "project"


def bucket_name() -> str:
    """Bucket personnel Onyxia : même nom que le namespace Kubernetes (module 03)."""
    missing = [var for var in REQUIRED_ENV if not os.environ.get(var)]
    if missing:
        raise OSError(f"Variables Onyxia absentes : {', '.join(missing)}. Lancer depuis vscode-pyspark.")
    return os.environ.get("LAB_BUCKET_NAME", os.environ["KUBERNETES_NAMESPACE"])


def layer_uri(layer: str) -> str:
    """URI s3a:// d'une couche médaillon : bronze, silver ou gold."""
    if layer not in {"bronze", "silver", "gold"}:
        raise ValueError(f"Couche inconnue : {layer}")
    return f"s3a://{bucket_name()}/{PROJECT_PREFIX}/{layer}"


def build_spark(app_name: str = "projet-bigdata", driver_memory: str = "1g") -> SparkSession:
    """Session `local[*]` : le service a 2000 Mi au total et VS Code en prend déjà ~900 Mi.

    `driver_memory` doit être fixé avant le démarrage de la JVM, donc ici et non via `spark.conf`.
    """
    bucket_name()  # échoue tôt si l'environnement Onyxia est incomplet
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    spark = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.shuffle.partitions", "4")  # quelques Mo : 200 partitions seraient vides
        .config("spark.sql.session.timeZone", "Europe/Paris")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.hadoop.fs.s3a.endpoint", f"https://{os.environ['AWS_S3_ENDPOINT']}")
        .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
        .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
        )
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark
