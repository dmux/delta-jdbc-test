FROM python:3.11-slim

RUN apt-get update -qq && apt-get install -y --no-install-recommends \
        curl default-jdk-headless \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Locate Spark home (pyspark ships its own Spark)
RUN python3 -c "import pyspark, os; print(os.path.dirname(pyspark.__file__))"

# PostgreSQL JDBC driver — placed in PySpark's own jars/ dir
RUN SPARK_JARS=$(python3 -c "import pyspark, os; print(os.path.join(os.path.dirname(pyspark.__file__), 'jars'))") && \
    curl -fsSL "https://jdbc.postgresql.org/download/postgresql-42.7.3.jar" \
         -o "$SPARK_JARS/postgresql-42.7.3.jar"

# ── Reproduce issue #5178 ──────────────────────────────────────────────────
# Add Derby *tools* JAR (split-Derby distribution, as shipped by Bitnami).
# derbytools registers org.apache.derby.client.ClientAutoloadedDriver via
# META-INF/services/java.sql.Driver, but derbyclient (which contains that
# class) is intentionally omitted — exactly the broken environment reported
# in the issue.
RUN SPARK_JARS=$(python3 -c "import pyspark, os; print(os.path.join(os.path.dirname(pyspark.__file__), 'jars'))") && \
    curl -fsSL \
    "https://repo1.maven.org/maven2/org/apache/derby/derbytools/10.16.1.1/derbytools-10.16.1.1.jar" \
    -o "$SPARK_JARS/derbytools-10.16.1.1.jar"

# ── Apply our fix ──────────────────────────────────────────────────────────
# Patch the installed pip_utils.py with the extra_excludes fix.
# In a real contribution this ships in the published delta-spark wheel.
COPY pip_utils_patched.py /tmp/pip_utils_patched.py
RUN DELTA_PKG=$(python3 -c "import delta, os; print(os.path.dirname(delta.__file__))") && \
    cp /tmp/pip_utils_patched.py "$DELTA_PKG/pip_utils.py"

COPY test_delta_jdbc.py .

ENV PYTHONUNBUFFERED=1

CMD ["python3", "/app/test_delta_jdbc.py"]
