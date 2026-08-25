FROM apache/spark:3.5.3-scala2.12-java17-python3

WORKDIR /opt/analytics
COPY job.py .

CMD ["/opt/spark/bin/spark-submit", "--master", "local[*]", "--packages", "com.clickhouse:clickhouse-jdbc:0.8.5:all", "/opt/analytics/job.py"]
