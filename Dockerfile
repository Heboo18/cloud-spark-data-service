# One image for the Spark master, the workers and the web app (same Python on driver and executors).
ARG SPARK_IMAGE=spark:3.5.3-scala2.12-java17-python3-ubuntu
FROM ${SPARK_IMAGE}
USER root
RUN apt-get update && apt-get install -y --no-install-recommends python3-pip curl unzip \
    && rm -rf /var/lib/apt/lists/*
COPY requirements.txt /tmp/requirements.txt
RUN pip3 install --no-cache-dir -r /tmp/requirements.txt
ENV PYSPARK_PYTHON=python3 PYSPARK_DRIVER_PYTHON=python3 PYTHONUNBUFFERED=1 DATA_ROOT=/data
WORKDIR /app
COPY app /app
COPY scripts /scripts
