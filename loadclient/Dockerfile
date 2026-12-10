FROM python:3.11-slim

WORKDIR /app
COPY load_client.py /app/load_client.py

HEALTHCHECK --interval=10s --timeout=3s --start-period=15s --retries=6 \
  CMD python -c "import urllib.request;urllib.request.urlopen('http://sealweb:8080/admin/status',timeout=3)" || exit 1

CMD ["python", "-I", "load_client.py"]
