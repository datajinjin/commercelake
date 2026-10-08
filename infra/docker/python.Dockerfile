FROM python:3.11-slim
COPY requirements-generator.txt /tmp/requirements-generator.txt
RUN pip install --no-cache-dir -r /tmp/requirements-generator.txt
WORKDIR /app
COPY domain ./domain
COPY generator ./generator
COPY tools ./tools
COPY debezium ./debezium
ENV PYTHONPATH=/app
RUN useradd --create-home --uid 10001 app
USER app
