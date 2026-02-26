FROM python:3.11-slim

WORKDIR /app

# Install dependencies first for Docker layer caching
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy the application code
COPY app/ ./app/

# Ensure real-time console output
ENV PYTHONUNBUFFERED=1

CMD ["python", "app/consumer.py"]