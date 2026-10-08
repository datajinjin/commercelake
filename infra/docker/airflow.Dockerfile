FROM apache/airflow:2.9.3-python3.11
USER root
# Static docker CLI only (no daemon): DAG tasks run `docker exec commercelake-spark ...`.
ARG DOCKER_CLI_VERSION=27.1.1
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates \
 && ARCH="$(uname -m)" \
 && curl -fsSL "https://download.docker.com/linux/static/stable/${ARCH}/docker-${DOCKER_CLI_VERSION}.tgz" \
    | tar -xz -C /usr/local/bin --strip-components=1 docker/docker \
 && apt-get purge -y curl && rm -rf /var/lib/apt/lists/*
USER airflow
