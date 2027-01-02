FROM python:3.11-slim

WORKDIR /app

ENV PYTHONUNBUFFERED=1

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

ENV FORWARDED_ALLOW_IPS=""

CMD ["uvicorn", "digital_twin:app", "--host", "0.0.0.0", "--port", "8000"]