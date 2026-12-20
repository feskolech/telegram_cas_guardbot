FROM python:3.12-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

# the base image ships an older pip with known advisories
RUN pip install -U "pip>=26.2"

COPY requirements.txt .
RUN pip install -r requirements.txt

COPY app ./app
COPY admin ./admin

# run unprivileged; UID/GID should own ./data on the host (override with build args)
ARG UID=1000
ARG GID=1000
RUN groupadd -g "${GID}" app && useradd -u "${UID}" -g app -M -s /usr/sbin/nologin app
USER app

# bot: heartbeat file is refreshed every minute by the health loop
HEALTHCHECK --interval=60s --timeout=5s --start-period=60s --retries=3 \
  CMD python -c "import os,sys,time; p=os.getenv('HEARTBEAT_PATH','/tmp/cas-guard-heartbeat'); sys.exit(0 if time.time()-os.path.getmtime(p)<240 else 1)"

CMD ["python", "-m", "app.main"]
