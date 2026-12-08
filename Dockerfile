FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    ONG_CONFIG_PATH=/config \
    ONG_LOG_PATH=/tmp/ong_tsdb_logs

WORKDIR /app

RUN apt-get update \
    && apt-get install --no-install-recommends -y libtk8.6 \
    && rm -rf /var/lib/apt/lists/*

COPY pyproject.toml README.md LICENSE requirements.txt ./
COPY src ./src

RUN pip install --no-cache-dir .

RUN groupadd --gid 1000 ongtsdb \
    && useradd --uid 1000 --gid 1000 --create-home --shell /usr/sbin/nologin ongtsdb \
    && mkdir -p /data \
    && chown ongtsdb:ongtsdb /data

USER 1000:1000

EXPOSE 5000

CMD ["python", "-m", "ong_tsdb.server"]
