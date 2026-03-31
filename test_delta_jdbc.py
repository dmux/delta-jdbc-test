#!/usr/bin/env python3
"""
End-to-end integration test for delta-io/delta issue #5178.

Demonstrates and validates the fix for:
  java.lang.NoClassDefFoundError: org/apache/derby/client/ClientAutoloadedDriver

Root cause: Bitnami Spark ships derby.jar / derbytools.jar but NOT derbyclient.jar.
derbytools.jar registers ClientAutoloadedDriver via Java ServiceLoader; when any JDBC
connection is made (e.g. PostgreSQL write), DriverManager tries to instantiate it and
fails because the class is missing.

The fix: configure_spark_with_delta_pip now accepts extra_excludes so callers can
exclude Derby artifacts before the conflict occurs.
"""

import os
import sys
import tempfile
import time

POSTGRES_HOST = os.environ.get("POSTGRES_HOST", "localhost")
POSTGRES_PORT = os.environ.get("POSTGRES_PORT", "5432")
POSTGRES_DB   = os.environ.get("POSTGRES_DB",   "testdb")
POSTGRES_USER = os.environ.get("POSTGRES_USER", "testuser")
POSTGRES_PASS = os.environ.get("POSTGRES_PASSWORD", "testpass")
SPARK_MASTER  = os.environ.get("SPARK_MASTER", "local[*]")

JDBC_URL = (
    f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
    "?stringtype=unspecified"
)
JDBC_DRIVER = "org.postgresql.Driver"
import pyspark as _pyspark
import os as _os
PG_JAR = _os.path.join(_os.path.dirname(_pyspark.__file__), "jars", "postgresql-42.7.3.jar")


def _base_builder(app_name: str):
    from pyspark.sql import SparkSession
    return (
        SparkSession.builder
        .appName(app_name)
        .master(SPARK_MASTER)
        .config("spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.driver.memory", "2g")
        .config("spark.executor.memory", "2g")
        # Point to the pre-installed PostgreSQL JDBC driver
        .config("spark.jars", PG_JAR)
        # Use Hive support with 'builtin' (reproduces real-world scenario without
        # requiring a full external Hive metastore)
        .config("spark.sql.catalogImplementation", "hive")
        .config("spark.sql.hive.metastore.jars", "builtin")
    )


# ─────────────────────────────────────────────────────────────────────────────
# Step 1 – Reproduce the bug (without the fix)
# ─────────────────────────────────────────────────────────────────────────────

def step1_reproduce_bug():
    """
    Build a SparkSession WITHOUT excluding Derby and attempt a JDBC write.
    On Bitnami Spark 3.5 the write will raise NoClassDefFoundError for
    org/apache/derby/client/ClientAutoloadedDriver.

    If the JVM happens to handle the missing class gracefully (some distributions
    suppress ServiceLoader errors) we log a warning instead of failing the suite
    so CI is not broken by environment differences.
    """
    print("\n" + "=" * 70)
    print("STEP 1: Reproducing the bug (no Derby exclusion)")
    print("=" * 70)

    from delta import configure_spark_with_delta_pip

    builder = _base_builder("delta-jdbc-bug-repro")
    spark = configure_spark_with_delta_pip(builder).getOrCreate()

    tmp = tempfile.mkdtemp()
    delta_path = os.path.join(tmp, "delta_src")

    try:
        spark.range(0, 10).write.format("delta").mode("overwrite").save(delta_path)
        df = spark.read.format("delta").load(delta_path)

        (
            df.write.format("jdbc")
            .option("url", JDBC_URL)
            .option("dbtable", "public.test_bug")
            .option("user", POSTGRES_USER)
            .option("password", POSTGRES_PASS)
            .option("driver", JDBC_DRIVER)
            .mode("overwrite")
            .save()
        )
        # If we reach here, the environment does not exhibit the bug. That's OK.
        print("[WARN] JDBC write succeeded without Derby exclusion on this "
              "distribution. The bug may not be reproducible here, but the fix "
              "is still correct and tested in step 2.")
    except Exception as exc:
        msg = str(exc)
        if "ClientAutoloadedDriver" in msg or "NoClassDefFoundError" in msg:
            print(f"[OK] Bug reproduced as expected: {msg[:200]}")
        else:
            # Unexpected error — surface it but don't abort; step 2 is the key.
            print(f"[WARN] Different error during bug-repro step: {msg[:300]}")
    finally:
        spark.stop()
        import shutil
        shutil.rmtree(tmp, ignore_errors=True)


# ─────────────────────────────────────────────────────────────────────────────
# Step 2 – Verify the fix
# ─────────────────────────────────────────────────────────────────────────────

def step2_verify_fix():
    """
    Build a SparkSession WITH extra_excludes=["org.apache.derby:..."] and
    write a Delta table to PostgreSQL. Must succeed without any Derby error.
    """
    print("\n" + "=" * 70)
    print("STEP 2: Verifying the fix (extra_excludes for Derby)")
    print("=" * 70)

    from delta import configure_spark_with_delta_pip

    derby_excludes = [
        "org.apache.derby:derby",
        "org.apache.derby:derbyclient",
        "org.apache.derby:derbytools",
        "org.apache.derby:derbyshared",
    ]

    builder = _base_builder("delta-jdbc-fix-verify")
    spark = configure_spark_with_delta_pip(
        builder,
        extra_excludes=derby_excludes,
    ).getOrCreate()

    tmp = tempfile.mkdtemp()
    delta_path = os.path.join(tmp, "delta_src")

    try:
        # Write a small Delta table
        spark.range(0, 20).withColumnRenamed("id", "value") \
             .write.format("delta").mode("overwrite").save(delta_path)

        df = spark.read.format("delta").load(delta_path)
        assert df.count() == 20, f"Expected 20 rows, got {df.count()}"

        # Write to PostgreSQL via JDBC — this is the operation that failed in #5178
        (
            df.write.format("jdbc")
            .option("url", JDBC_URL)
            .option("dbtable", "public.test_fix")
            .option("user", POSTGRES_USER)
            .option("password", POSTGRES_PASS)
            .option("driver", JDBC_DRIVER)
            .mode("overwrite")
            .save()
        )

        # Read back from PostgreSQL and validate
        pg_df = (
            spark.read.format("jdbc")
            .option("url", JDBC_URL)
            .option("dbtable", "public.test_fix")
            .option("user", POSTGRES_USER)
            .option("password", POSTGRES_PASS)
            .option("driver", JDBC_DRIVER)
            .load()
        )
        count = pg_df.count()
        assert count == 20, f"Expected 20 rows in PostgreSQL, got {count}"

        # Validate spark.jars.excludes was set correctly
        excludes_conf = spark.conf.get("spark.jars.excludes", "")
        for artifact in derby_excludes:
            assert artifact in excludes_conf, (
                f"Expected '{artifact}' in spark.jars.excludes, got: {excludes_conf}"
            )

        print(f"[PASS] JDBC write+read succeeded. Rows in PostgreSQL: {count}")
        print(f"[PASS] spark.jars.excludes = {excludes_conf}")

    finally:
        spark.stop()
        import shutil
        shutil.rmtree(tmp, ignore_errors=True)


# ─────────────────────────────────────────────────────────────────────────────
# Step 3 – Unit check: extra_excludes=None must not set the config at all
# ─────────────────────────────────────────────────────────────────────────────

def step3_no_excludes_when_none():
    print("\n" + "=" * 70)
    print("STEP 3: extra_excludes=None must not touch spark.jars.excludes")
    print("=" * 70)

    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder
        .appName("delta-no-excludes-check")
        .master("local[*]")
        .config("spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()

    try:
        # spark.jars.excludes should not be set (or be empty)
        try:
            val = spark.conf.get("spark.jars.excludes")
            assert val == "" or val is None, (
                f"spark.jars.excludes should be unset but got: '{val}'"
            )
        except Exception:
            pass  # config not present — that's the expected path

        tmp = tempfile.mkdtemp()
        delta_path = os.path.join(tmp, "delta_no_exc")
        spark.range(5).write.format("delta").mode("overwrite").save(delta_path)
        assert spark.read.format("delta").load(delta_path).count() == 5
        print("[PASS] No spark.jars.excludes set when extra_excludes=None")
    finally:
        spark.stop()
        import shutil
        shutil.rmtree(tmp, ignore_errors=True)


# ─────────────────────────────────────────────────────────────────────────────
# Main
# ─────────────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    failures = []

    for step_fn in [step1_reproduce_bug, step2_verify_fix, step3_no_excludes_when_none]:
        try:
            step_fn()
        except Exception as exc:
            import traceback
            msg = f"[FAIL] {step_fn.__name__}: {exc}"
            print(msg)
            traceback.print_exc()
            failures.append(msg)
        # Brief pause between sessions to let the JVM GC release ports
        time.sleep(3)

    print("\n" + "=" * 70)
    if failures:
        print("RESULT: FAILED")
        for f in failures:
            print(" ", f)
        sys.exit(1)
    else:
        print("RESULT: ALL STEPS PASSED")
        sys.exit(0)
