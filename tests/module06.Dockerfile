FROM python:3.11-slim
WORKDIR /app
COPY ml/prediction/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt \
    && pip install --no-cache-dir --index-url https://download.pytorch.org/whl/cpu 'torch>=2.6,<3'
COPY ml/*.py /app/ml/
COPY ml/prediction/ /app/ml/prediction/
COPY ml/models/ /app/ml/models/
COPY ml/data/ /app/ml/data/
COPY tests/module06_integration_worker.py tests/module06_integration_probe.py tests/module06_checkpoint_observer.py /app/tests/
ENV PYTHONPATH=/app PYTHONUNBUFFERED=1
COPY tests/module06_network_probe.py tests/module06_hosted_readers.py tests/module06_service_adapters.py tests/module06_live_collectors.py tests/module06_compose_guard.py tests/module06_execution_infrastructure.py tests/module06_evidence_collectors.py /app/tests/
