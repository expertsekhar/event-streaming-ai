FROM python:3.11-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1
WORKDIR /app
COPY capstone-projects/enterprise-intelligence-operations-center/requirements.txt /tmp/capstone-requirements.txt
COPY capstone-projects/enterprise-intelligence-operations-center/postgres/requirements.txt /tmp/postgres-requirements.txt
COPY capstone-projects/enterprise-intelligence-operations-center/observability-requirements.txt /tmp/observability-requirements.txt
RUN python -m pip install --upgrade pip \
    && python -m pip install -r /tmp/capstone-requirements.txt -r /tmp/postgres-requirements.txt -r /tmp/observability-requirements.txt
COPY capstone-projects/enterprise-intelligence-operations-center/ /app/
USER 10001:10001
CMD ["python", "agentic_runtime.py", "--help"]
