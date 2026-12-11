FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    ARCHIVE_VOLUME=/data/archive \
    ARCHIVE_PORT=8080 \
    ARCHIVE_SLOTS=4 \
    ARCHIVE_STAGING_LIMIT=8388608

WORKDIR /srv
COPY app ./app

# The volume is intentionally declared so `docker compose down` never removes
# receipted blocks; only an explicit `-v` or manual delete does.
VOLUME ["/data/archive"]

RUN useradd --system --uid 10001 --home /srv archive \
    && mkdir -p /data/archive \
    && chown -R archive:archive /data /srv
USER archive

EXPOSE 8080
HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
  CMD python3 -c "import os,urllib.request; urllib.request.urlopen('http://127.0.0.1:'+os.environ.get('ARCHIVE_PORT','8080')+'/api/health', timeout=2)"

CMD ["python3", "-m", "app.main"]
