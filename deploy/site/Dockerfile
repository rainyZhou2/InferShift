FROM python:3.13-slim
WORKDIR /opt/infershift
COPY workers/site.py workers/site_events.py workers/site_metrics.py workers/site_mig.py workers/site_transport.py ./workers/
COPY workers/evidence.py workers/sources.py workers/drain.py workers/telemetry.py ./workers/
USER 65532:65532
ENTRYPOINT ["python3","-B","-m","workers.site","pool"]
