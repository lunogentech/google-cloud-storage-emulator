FROM python:3.13-slim
ARG SDK_VERSION=3.18.2
RUN pip install --no-cache-dir -q --root-user-action=ignore google-cloud-storage==${SDK_VERSION} cryptography
WORKDIR /suite
COPY *.py ./
CMD ["python", "-u", "suite.py"]
