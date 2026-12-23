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
                .config("spark.ui.enabled", "false")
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

        Dataset<Row> clean = raw.select(
                        from_json(col("value").cast("string"), EVENT).alias("item"),
                        col("key").cast("string").alias("kafka_key"),
                        get_json_object(col("value").cast("string"), "$.payload").alias("payload_json"),
                        col("partition").alias("raw_partition"), col("offset").alias("raw_offset"))
                .select("item.*", "kafka_key", "payload_json", "raw_partition", "raw_offset")
                .withColumn("event_time", try_to_timestamp(col("event_time")))
                .withColumn("ingested_at", try_to_timestamp(col("ingested_at")))
                .filter(col("source").isin("pypi", "hacker_news", "stackoverflow")
                        .and(length(trim(col("event_id"))).gt(0))
                        .and(length(trim(col("topic"))).gt(0))
                        .and(col("topic").equalTo(col("kafka_key")))
                        .and(length(trim(col("title"))).gt(0))
                        .and(col("event_time").isNotNull())
                        .and(col("ingested_at").isNotNull())
                        .and(col("event_time").leq(expr("ingested_at + INTERVAL 5 MINUTES")))
                        .and(col("ingested_at").leq(expr("current_timestamp() + INTERVAL 5 MINUTES"))))
                .drop("kafka_key")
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
