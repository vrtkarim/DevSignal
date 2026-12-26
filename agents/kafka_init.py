"""Create all pipeline topics in one Kafka Admin request, including on a partial restart."""
import os

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

TOPICS = ("data.raw", "data.cleaned", "data.features", "events.detected",
          "agents.requests", "agents.results", "decisions", "data.deadletter", "data.late")


def main():
    client = AdminClient({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"]})
    jobs = client.create_topics(
        [NewTopic(topic, num_partitions=3, replication_factor=1) for topic in TOPICS],
        request_timeout=60, operation_timeout=45,
    )
    for topic, job in jobs.items():
        try:
            job.result()
        except KafkaException as error:
            if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
        print(f"Ready: {topic}")


if __name__ == "__main__":
    main()
