FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY naive_server.py naive_client.py ./

CMD ["python", "naive_server.py"]
