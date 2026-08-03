FROM apache/spark-py:v3.5.1

USER root
WORKDIR /opt/app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY src/ ./src/

ENTRYPOINT ["/opt/spark/bin/spark-submit", "/opt/app/src/app.py"]
