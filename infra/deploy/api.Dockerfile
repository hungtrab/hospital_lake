FROM python:3.12-slim
# pyarrow + PyYAML: the Demo page generates its example batch with generators/batch_generator.
RUN pip install --no-cache-dir kafka-python==2.2.15 pyarrow==26.0.0 PyYAML==6.0.3 pymongo==4.10.1
WORKDIR /app
ENV PYTHONPATH=/app PYTHONUNBUFFERED=1
RUN useradd --uid 10001 --create-home hospital && mkdir /state && chown hospital /state
# Kubernetes runs this image as-is; the VPS Compose file bind-mounts the repo over /app.
COPY dashboard ./dashboard
COPY generators ./generators
COPY spark ./spark
COPY sql ./sql
# The GKE ops bot runs from this image too (infra/k8s/gke/ops-bot.yaml).
COPY ops ./ops
USER hospital
CMD ["python", "-m", "dashboard.hospital.server"]
