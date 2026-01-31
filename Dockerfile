FROM python:3.11-slim

WORKDIR /app

# Instalamos dependencias del sistema si TikTokLive las necesita (ej. libssl, etc.)
RUN apt-get update && apt-get install -y \
    build-essential \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY listener_manager.py .

CMD ["python", "listener_manager.py"]
