FROM apache/spark:3.5.3-python3
USER root
WORKDIR /opt/aegisc2/batch-analytics
COPY pyproject.toml ./
COPY src ./src
RUN pip install --no-cache-dir --no-deps -e .
USER spark
ENTRYPOINT ["/opt/spark/bin/spark-submit"]
CMD ["/opt/aegisc2/batch-analytics/src/batch/jobs/archive_telemetry.py"]
