FROM apache/spark:3.5.1-python3
USER root
RUN (python3 -m pip --version || (apt-get update && apt-get install -y --no-install-recommends python3-pip && rm -rf /var/lib/apt/lists/*))
RUN python3 -m pip install --no-cache-dir --upgrade pip
COPY requirements-spark.txt /tmp/requirements-spark.txt
RUN python3 -m pip install --no-cache-dir -r /tmp/requirements-spark.txt
RUN mkdir -p /opt/ivy /opt/checkpoints /opt/commercelake
ENV PYTHONPATH=/opt/commercelake \
    PYSPARK_PYTHON=python3 \
    PATH="/opt/spark/bin:${PATH}"
WORKDIR /opt/commercelake
