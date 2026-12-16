FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . /app/knowledge_map
# OpenShift assigns an arbitrary UID; directories remain writable by the root group.
RUN mkdir -p /data/inbox /data/output && chgrp -R 0 /app /data && chmod -R g=u /app /data
EXPOSE 8004
USER 1001:0
CMD ["uvicorn", "knowledge_map.main:app", "--host", "0.0.0.0", "--port", "8004"]
