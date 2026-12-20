FROM python:3.12-alpine

ARG VERSION=
ARG REVISION=unknown
ARG CREATED=
ARG SOURCE=https://github.com/ksmarty/traefik-autostart

LABEL org.opencontainers.image.title="traefik-autostart-controller" \
      org.opencontainers.image.description="Wake-on-request controller for Traefik Autostart" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${REVISION}" \
      org.opencontainers.image.created="${CREATED}" \
      org.opencontainers.image.source="${SOURCE}"

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    AUTOSTART_VERSION="${VERSION}" \
    AUTOSTART_REVISION="${REVISION}" \
    AUTOSTART_CREATED="${CREATED}" \
    AUTOSTART_SOURCE="${SOURCE}"

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

EXPOSE 5000

HEALTHCHECK --interval=30s --timeout=10s --start-period=10s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:5000/health', timeout=5)" || exit 1

CMD ["python", "main.py"]
