FROM python:3.11-slim

WORKDIR /app
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY app /app/app
COPY static /app/static

EXPOSE 8080
HEALTHCHECK --interval=10s --timeout=3s --start-period=20s --retries=6 \
  CMD python -c "import urllib.request,json;json.load(urllib.request.urlopen('http://127.0.0.1:8080/admin/status',timeout=3))" || exit 1

CMD ["python", "-m", "app.main"]
