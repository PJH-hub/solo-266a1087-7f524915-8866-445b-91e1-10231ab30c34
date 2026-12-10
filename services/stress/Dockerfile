FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    REPORT_HOST=0.0.0.0 \
    REPORT_PORT=9090 \
    WORKERS=12 \
    DURATION_SEC=600

WORKDIR /app
COPY client.py /app/client.py

EXPOSE 9090

HEALTHCHECK --interval=5s --timeout=3s --start-period=5s --retries=12 \
  CMD python -c "import urllib.request as u,sys; o=u.build_opener(u.ProxyHandler({})); r=o.open('http://127.0.0.1:9090/health',timeout=3); sys.exit(0 if r.status==200 else 1)" || exit 1

CMD ["python", "/app/client.py"]
