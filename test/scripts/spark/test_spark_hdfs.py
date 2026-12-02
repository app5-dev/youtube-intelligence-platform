
import os

from pyspark.sql import SparkSession


HDFS_URI = os.getenv(
    "HDFS_URI",
    "hdfs://namenode:8020",
)

BRONZE_PATH = (
    f"{HDFS_URI}/youtube/bronze/videos/initial"
)


def main():
    spark = (
        SparkSession.builder
        .appName("YouTube-HDFS-Connectivity-Test")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.port", "4040")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        print("=== SPARK + HDFS TEST ===")
        print("Spark version:", spark.version)
        print("HDFS URI:", HDFS_URI)

        # Access the Hadoop filesystem through Spark's JVM.
        jvm = spark.sparkContext._jvm
        hadoop_conf = (
            spark.sparkContext._jsc.hadoopConfiguration()
        )

        uri = jvm.java.net.URI(HDFS_URI)

        filesystem = (
            jvm.org.apache.hadoop.fs.FileSystem.get(
                uri,
                hadoop_conf,
            )
        )

        root = jvm.org.apache.hadoop.fs.Path(
            "/youtube/bronze/videos/initial"
        )

        assert filesystem.exists(root), (
            "HDFS Bronze directory does not exist"
        )

        print("HDFS filesystem access: PASSED")

        statuses = filesystem.listStatus(root)

        print("\nBronze channel directories:")

        for status in statuses:
            print(" -", status.getPath().getName())

        # Read the raw JSON files as text first.
        # We deliberately avoid making assumptions about
        # the JSON schema in this connectivity test.
        df = (
            spark.read
            .option("recursiveFileLookup", "true")
            .text(BRONZE_PATH)
        )

        print("\nRaw text line count:", df.count())

        print("\nSample raw lines:")

        df.show(
            5,
            truncate=100,
        )

        print("\nSPARK + HDFS CONNECTIVITY: PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
