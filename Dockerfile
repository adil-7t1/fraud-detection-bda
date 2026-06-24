# ============================================================
#  FraudGuard Sentinel - Dockerfile (Linux packages)
#  Course  : CSDS4473 Big Data Analytics
#  Team    : Muhammad Adil Khan, Soban Saqib, Ahmed Imtiaz
# ============================================================

FROM eclipse-temurin:11-jdk-jammy

LABEL maintainer="Muhammad Adil Khan"
LABEL project="FraudGuard Sentinel"
LABEL version="1.0"

# ── Install Python 3.11 + pip ─────────────────────────────────
RUN apt-get update && apt-get install -y \
    python3.11 python3.11-dev python3-pip \
    wget curl procps \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

RUN update-alternatives --install /usr/bin/python python /usr/bin/python3.11 1 && \
    update-alternatives --install /usr/bin/python3 python3 /usr/bin/python3.11 1

# ── Java + PySpark environment ────────────────────────────────
ENV JAVA_HOME=/opt/java/openjdk
ENV PATH=$JAVA_HOME/bin:$PATH
ENV PYSPARK_PYTHON=python3
ENV PYSPARK_DRIVER_PYTHON=python3
ENV SPARK_LOCAL_IP=127.0.0.1

WORKDIR /app

# ── Linux packages install (pip mirror se fast) ──────────────
COPY requirements.txt .
RUN pip3 install --no-cache-dir \
    --index-url https://pypi.tuna.tsinghua.edu.cn/simple \
    --extra-index-url https://pypi.org/simple \
    -r requirements.txt

# ── Project files ─────────────────────────────────────────────
COPY scripts/        ./scripts/
COPY models/         ./models/
COPY data/           ./data/
COPY output/         ./output/
COPY jars/           ./jars/
COPY dashboard.html  ./dashboard.html
COPY start_all.py    ./start_all.py

# Docker environment mein Kafka broker address set karo
ENV KAFKA_BROKER=kafka:9092

RUN mkdir -p output/fraud_alerts output/checkpoints

EXPOSE 3000
COPY start_container.py ./start_container.py
CMD ["python", "start_container.py"]
