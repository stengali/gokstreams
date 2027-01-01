#!/bin/bash
# A Kafka for the tests on localhost:9092, which notices dead workers in 6 seconds.
set -eu
docker run -d --name test-kafka -p 9092:9092 \
	-e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
	-e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
	-e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092 \
	-e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
	-e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
	-e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
	-e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
	-e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
	-e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
	-e KAFKA_GROUP_STREAMS_MIN_SESSION_TIMEOUT_MS=3000 \
	-e KAFKA_GROUP_STREAMS_SESSION_TIMEOUT_MS=6000 \
	-e KAFKA_GROUP_STREAMS_MIN_HEARTBEAT_INTERVAL_MS=500 \
	-e KAFKA_GROUP_STREAMS_HEARTBEAT_INTERVAL_MS=1000 \
	apache/kafka:4.4.0
for i in $(seq 60); do
	docker exec test-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list > /dev/null 2>&1 && exit
	sleep 1
done
docker logs test-kafka
exit 1
