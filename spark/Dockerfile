FROM apache/spark:4.0.1-python3 AS spark-runtime

FROM maven:3.9.11-eclipse-temurin-17 AS java-build
WORKDIR /build
COPY --from=spark-runtime /opt/spark/jars /spark-jars/
COPY java/src ./src
RUN mkdir -p classes \
    && javac --release 17 -cp '/spark-jars/*' -d classes src/main/java/devsignal/Normalize.java \
    && jar --create --file /build/normalize.jar -C classes .

FROM spark-runtime
USER root
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 TZ=UTC
RUN python3 -m pip install --no-cache-dir --only-binary=:all: "psycopg[binary]==3.2.9" \
    && install -d -o spark -g spark /data
COPY ivysettings.xml /tmp/ivysettings.xml
RUN printf 'pass\n' >/tmp/resolve.py \
    && /opt/spark/bin/spark-submit --master local[1] \
        --conf spark.jars.ivySettings=/tmp/ivysettings.xml \
        --conf spark.jars.ivy=/tmp/devsignal-ivy \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 /tmp/resolve.py \
    && cp /tmp/devsignal-ivy/jars/*spark-sql-kafka*.jar \
          /tmp/devsignal-ivy/jars/*spark-token-provider-kafka*.jar \
          /tmp/devsignal-ivy/jars/*kafka-clients*.jar \
          /tmp/devsignal-ivy/jars/*commons-pool2*.jar /opt/spark/jars/ \
    && rm -rf /tmp/devsignal-ivy
COPY --from=java-build /build/normalize.jar /app/normalize.jar
COPY analytics.py detection.py projects.py /app/
USER spark
ENTRYPOINT ["/opt/spark/bin/spark-submit", "--master", "local[2]", "--driver-memory", "1g"]
