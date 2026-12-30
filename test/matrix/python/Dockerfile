FROM python:3.13-slim
ARG SDK_VERSION=3.18.2
RUN pip install --no-cache-dir -q --root-user-action=ignore "google-cloud-storage[grpc]==${SDK_VERSION}" google-cloud-storage-control==1.17.0 cryptography
WORKDIR /suite
COPY *.py ./
CMD ["python", "-u", "main.py"]
