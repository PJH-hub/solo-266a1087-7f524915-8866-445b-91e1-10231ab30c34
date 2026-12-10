FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    STATE_DB_HOST=0.0.0.0 \
    STATE_DB_PORT=8080 \
    STATE_DATA_DIR=/data

WORKDIR /app
COPY server.py /app/server.py

RUN mkdir -p /data

EXPOSE 8080

HEALTHCHECK --interval=5s --timeout=3s --start-period=2s --retries=12 \
  CMD python -c "import urllib.request as u,sys; o=u.build_opener(u.ProxyHandler({})); r=o.open('http://127.0.0.1:8080/api/health',timeout=3); sys.exit(0 if r.status==200 else 1)" || exit 1

CMD ["python", "/app/server.py"]
