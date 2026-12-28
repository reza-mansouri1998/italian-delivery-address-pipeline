"""Bronze ingestion layer."""

import argparse
import sys
from pathlib import Path


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--project-root", required=True)
    args = parser.parse_args()

    project_root = Path(args.project_root)
    src_dir = project_root / "src"

    sys.path.insert(0, str(src_dir))

    import pyspark
    from pyspark.sql import SparkSession

    import delivery_pipeline

    print("Python version:", sys.version.split()[0])
    print("PySpark version:", pyspark.__version__)
    print("Package location:", delivery_pipeline.__file__)

    sql_file = project_root / "sql" / "quality_checks.sql"
    sql_file.read_text(encoding="utf-8")
    print("SQL file accessible:", sql_file.name)

    spark = SparkSession.builder.getOrCreate()

    print("Spark version:", spark.version)
    print("Spark test count:", spark.range(10).count())

    print("Cloud compatibility test passed.")


if __name__ == "__main__":
    main()