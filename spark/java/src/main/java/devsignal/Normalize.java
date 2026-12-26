package devsignal;

import org.apache.spark.api.java.function.VoidFunction2;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;
import org.apache.spark.sql.types.StructType;

import static org.apache.spark.sql.functions.*;

public final class Normalize {
    private static final String BROKER = "kafka:19092";
    private static final String ROOT = "/data";
    private static final StructType EVENT = (StructType) StructType.fromDDL("""
        event_id STRING, source STRING, topic STRING, event_time STRING, ingested_at STRING,
        title STRING, url STRING, tags ARRAY<STRING>
        """);

    public static void main(String[] args) throws Exception {
        SparkSession spark = SparkSession.builder()
                .appName("DevSignal Java normalization")
                .config("spark.sql.session.timeZone", "UTC")
                .config("spark.sql.shuffle.partitions", "4")
                .config("spark.ui.enabled", "true")
                .config("spark.ui.prometheus.enabled", "true")
                .getOrCreate();
        spark.sparkContext().setLogLevel("WARN");

        Dataset<Row> raw = spark.readStream().format("kafka")
                .option("kafka.bootstrap.servers", BROKER)
                .option("subscribe", "data.raw")
                .option("startingOffsets", "earliest")
                .option("maxOffsetsPerTrigger", 3000).load();

        StreamingQuery archive = raw.writeStream().format("parquet")
                .option("checkpointLocation", ROOT + "/checkpoints/raw")
                .option("path", ROOT + "/lake/raw")
                .trigger(Trigger.ProcessingTime("10 seconds"))
                .start();

        Dataset<Row> parsed = raw.select(
                        col("value").alias("raw_value"),
                        from_json(col("value").cast("string"), EVENT).alias("item"),
                        col("key").cast("string").alias("kafka_key"),
                        get_json_object(col("value").cast("string"), "$.payload").alias("payload_json"),
                        col("partition").alias("raw_partition"), col("offset").alias("raw_offset"))
                .select("item.*", "kafka_key", "payload_json", "raw_partition", "raw_offset", "raw_value")
                .withColumn("event_time", try_to_timestamp(col("event_time")))
                .withColumn("ingested_at", try_to_timestamp(col("ingested_at")))
                .withColumn("reason", expr("""
                    CASE
                      WHEN source IS NULL OR source NOT IN
                        ('github','hacker_news','stackoverflow','pypi','devto','huggingface') THEN 'invalid_source_or_json'
                      WHEN event_id IS NULL OR NOT startswith(event_id, concat(source, ':'))
                        OR length(trim(event_id)) <= length(source)+1 THEN 'invalid_event_id'
                      WHEN topic IS NULL OR trim(topic) = '' OR kafka_key IS NULL OR topic <> kafka_key THEN 'invalid_key'
                      WHEN title IS NULL OR trim(title) = '' OR url IS NULL OR trim(url) = '' THEN 'missing_content'
                      WHEN payload_json IS NULL OR NOT startswith(payload_json, '{') THEN 'invalid_payload'
                      WHEN NOT coalesce(CASE source
                        WHEN 'github' THEN get_json_object(payload_json, '$.kind') IN ('issue','pull_request')
                        WHEN 'huggingface' THEN get_json_object(payload_json, '$.kind') IN ('model','dataset')
                        WHEN 'devto' THEN get_json_object(payload_json, '$.kind') = 'article'
                        WHEN 'pypi' THEN get_json_object(payload_json, '$.kind') = 'release'
                        ELSE true END, false) THEN 'invalid_kind'
                      WHEN event_time IS NULL OR ingested_at IS NULL THEN 'invalid_timestamp'
                      WHEN event_time > ingested_at + INTERVAL 5 MINUTES
                        OR ingested_at > current_timestamp() + INTERVAL 5 MINUTES THEN 'future_timestamp'
                    END
                    """));

        // Delay is a diagnostic. Spark may still accept an old event during a backfill.
        StreamingQuery quality = parsed
                .filter("reason IS NOT NULL OR event_time < ingested_at - INTERVAL 30 MINUTES")
                .select(when(col("reason").isNull(), "data.late").otherwise("data.deadletter").alias("topic"),
                        concat_ws(":", lit("data.raw"), col("raw_partition"), col("raw_offset")).alias("key"),
                        to_json(struct(col("raw_partition"), col("raw_offset"), col("kafka_key"),
                                col("source"), col("event_id"), col("topic"), col("event_time"), col("ingested_at"),
                                coalesce(col("reason"), lit("ingestion_delay_over_30m")).alias("reason"),
                                expr("unix_timestamp(ingested_at) - unix_timestamp(event_time)").alias("delay_seconds"),
                                when(col("reason").isNotNull().and(length(col("raw_value")).leq(32768)),
                                        base64(col("raw_value"))).alias("raw_base64"))).alias("value"))
                .writeStream().format("kafka")
                .option("kafka.bootstrap.servers", BROKER)
                .option("kafka.enable.idempotence", "true")
                .option("checkpointLocation", ROOT + "/checkpoints/quality-v1")
                .trigger(Trigger.ProcessingTime("10 seconds"))
                .start();

        Dataset<Row> clean = parsed.filter(col("reason").isNull())
                .drop("kafka_key", "raw_value", "reason")
                .withWatermark("ingested_at", "2 hours")
                .dropDuplicatesWithinWatermark(new String[]{"event_id"});

        StreamingQuery normalized = clean.writeStream()
                .option("checkpointLocation", ROOT + "/checkpoints/clean")
                .trigger(Trigger.ProcessingTime("10 seconds"))
                .foreachBatch((VoidFunction2<Dataset<Row>, Long>) Normalize::publish)
                .start();
        try {
            spark.streams().awaitAnyTermination();
        } finally {
            archive.stop();
            quality.stop();
            normalized.stop();
            spark.stop();
        }
    }

    private static void publish(Dataset<Row> batch, Long id) {
        batch.persist();
        try {
            if (batch.isEmpty()) return;
            batch.write().mode("overwrite").parquet(ROOT + "/lake/cleaned/batch_id=" + id);
            batch.select(col("topic").alias("key"), to_json(struct(col("*"))).alias("value"))
                    .write().format("kafka")
                    .option("kafka.bootstrap.servers", BROKER)
                    .option("kafka.enable.idempotence", "true")
                    .option("topic", "data.cleaned").save();
            System.out.printf("java normalized batch %d%n", id);
        } finally {
            batch.unpersist();
        }
    }
}
