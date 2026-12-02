
import json

from pyspark.sql import SparkSession
from pyspark.sql.functions import col


BRONZE_PATH = (
    "hdfs://namenode:8020"
    "/youtube/bronze/videos/initial"
)


def main():
    spark = (
        SparkSession.builder
        .appName("Bronze-Schema-Inspection")
        .master("local[2]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        print("=== BRONZE SCHEMA INSPECTION ===")

        # One DataFrame row per physical file.
        df = (
            spark.read
            .format("binaryFile")
            .option("recursiveFileLookup", "true")
            .option("pathGlobFilter", "*.json")
            .load(BRONZE_PATH)
        )

        file_count = df.count()
        print("Number of JSON files:", file_count)

        df.select(
            "path",
            "length"
        ).show(10, truncate=False)

        # Inspect up to five individual JSON documents.
        samples = df.select(
            "path",
            "content"
        ).limit(5).collect()

        valid = 0
        invalid = 0

        for row in samples:
            print("\n--- FILE ---")
            print("Path:", row.path)

            content = bytes(row.content).decode("utf-8-sig")

            try:
                data = json.loads(content)
            except json.JSONDecodeError as exc:
                invalid += 1
                print("INVALID JSON:", str(exc))
                print(
                    "First 100 characters:",
                    repr(content[:100])
                )
                continue

            valid += 1

            print("Root type:", type(data).__name__)

            if isinstance(data, dict):
                print("Root keys:", list(data.keys()))

                for key, value in data.items():
                    print(
                        f"{key}: {type(value).__name__}"
                    )

                    if isinstance(value, list):
                        print(
                            f"  Items: {len(value)}"
                        )

                        if value and isinstance(value[0], dict):
                            print(
                                "  First item keys:",
                                list(value[0].keys())
                            )

                    elif isinstance(value, dict):
                        print(
                            "  Nested keys:",
                            list(value.keys())
                        )

            elif isinstance(data, list):
                print("Items:", len(data))

                if data and isinstance(data[0], dict):
                    print(
                        "First item keys:",
                        list(data[0].keys())
                    )

        print("\n=== RESULTS ===")
        print("Samples inspected:", len(samples))
        print("Valid JSON samples:", valid)
        print("Invalid JSON samples:", invalid)

        if valid == 0:
            raise RuntimeError(
                "No valid JSON sample found"
            )

        print("BRONZE SCHEMA INSPECTION: PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()

