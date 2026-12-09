FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 SERVICE_NAME=consumer
WORKDIR /app
COPY services/consumer/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY shared/obs.py services/consumer/main.py ./
RUN useradd --create-home --uid 10001 app
USER app
CMD ["python", "main.py"]
