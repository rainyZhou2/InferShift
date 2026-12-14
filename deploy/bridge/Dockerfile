FROM python:3.13-slim
WORKDIR /opt/infershift
COPY workers/ ./workers/
USER 65532:65532
ENTRYPOINT ["python3","-B","-m","workers.bridge"]
