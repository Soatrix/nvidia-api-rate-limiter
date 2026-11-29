FROM python:3.12-slim-bookworm
LABEL org.opencontainers.image.source="https://github.com/Soatrix/nvidia-api-rate-limiter"
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 HOST=0.0.0.0 PORT=8000
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt && useradd --system --uid 10001 --no-create-home proxy
COPY nvidia_proxy.py .
USER 10001
EXPOSE 8000
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s CMD python -c "import os,urllib.request; urllib.request.urlopen('http://127.0.0.1:'+os.environ.get('PORT','8000')+'/health',timeout=4).close()"
CMD ["python", "nvidia_proxy.py"]
