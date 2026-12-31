FROM python:3.12-alpine
RUN apk add --no-cache su-exec && adduser -D -u 10001 app
WORKDIR /app
COPY hub.py entrypoint.sh /app/
RUN chmod +x /app/entrypoint.sh
ENV HUB_CONFIG=/app/config/identities.json HUB_DB=/data/hub.db HUB_PORT=8787
EXPOSE 8787
HEALTHCHECK --interval=30s --timeout=5s \
  CMD wget -qO- http://127.0.0.1:8787/healthz || exit 1
ENTRYPOINT ["/app/entrypoint.sh"]
