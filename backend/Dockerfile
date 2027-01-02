FROM python:3.11-slim

WORKDIR /app

ENV PYTHONUNBUFFERED=1

COPY requirements.txt requirements-module12.txt ./
RUN pip install --no-cache-dir -r requirements-module12.txt

COPY . .

ENV FORWARDED_ALLOW_IPS=""

CMD ["uvicorn", "digital_twin:app", "--host", "0.0.0.0", "--port", "8000"]