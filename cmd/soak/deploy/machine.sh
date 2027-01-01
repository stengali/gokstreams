#!/bin/bash
# machine.sh: what each machine of the long test runs, in a container as on a
# rented machine. /opt/soak holds the programs, kafka/ and env, which sets:
#   ROLE (kafka, work or control), INDEX (from 0), START (seconds since 1970),
#   KAFKA (addresses of the three Kafka machines), and optionally
#   FLAGS (more flags for soak), HEAP (for Kafka), REBOOT (see soak -reboot) and
#   BUCKET (s3://... or gs://..., for the report and the logs)
#   and REPORT (another one for the report).
# With a file as its argument it reads that instead of env, so that a machine can
# have two roles, each run by a service of its own.
set -eu
cd /opt/soak
set -a; . "${1:-./env}"; set +a
export PATH=/opt/soak:$PATH
read -r -a ips <<< "$KAFKA"
brokers=$(printf '%s:9092,' "${ips[@]}")
common=(-broker "${brokers%,}" -start "$START" -machine "$INDEX" -dir /var/lib/soak ${FLAGS:-})
mkdir -p /var/lib/soak /var/lib/kafka

if [ -n "${BUCKET:-}" ]; then
	copy() { case $BUCKET in gs:*) gcloud storage cp --quiet "$@" ;; *) aws s3 cp --quiet "$@" ;; esac > /dev/null 2>&1 || true; }
	(for ((n = 0; ; n++)); do
		sleep 300
		if [ $ROLE = control ]; then copy /var/lib/soak/report.txt "${REPORT:-$BUCKET}/report.txt"; fi
		if [ $((n % 12)) = 0 ]; then
			tar cz -C /var/lib/soak --exclude state --exclude checker.gob --exclude '*.new' . > /tmp/logs-$ROLE.tgz 2> /dev/null || true
			copy /tmp/logs-$ROLE.tgz "$BUCKET/logs/$ROLE$INDEX.tgz"
		fi
	done) &
fi

case $ROLE in
kafka)
	me=${ips[$INDEX]}
	peers=$(printf '%s\n' "${ips[@]}" | grep -vFx "$me" | paste -sd,)
	cat > server.properties <<P
process.roles=broker,controller
node.id=$((INDEX + 1))
controller.quorum.voters=1@${ips[0]}:9093,2@${ips[1]}:9093,3@${ips[2]}:9093
listeners=PLAINTEXT://$me:9092,CONTROLLER://$me:9093
advertised.listeners=PLAINTEXT://$me:9092
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs=/var/lib/kafka/data
auto.create.topics.enable=false
default.replication.factor=3
min.insync.replicas=2
offsets.topic.replication.factor=3
transaction.state.log.replication.factor=3
transaction.state.log.min.isr=2
# A worker that died is replaced after 10 seconds, not 45.
group.streams.min.session.timeout.ms=6000
group.streams.session.timeout.ms=10000
group.streams.min.heartbeat.interval.ms=1000
group.streams.heartbeat.interval.ms=3000
transaction.abort.timed.out.transaction.cleanup.interval.ms=1000
P
	export KAFKA_HEAP_OPTS=-Xmx${HEAP:-3g} LOG_DIR=/var/lib/kafka/logs
	# Does nothing if that was done before.
	kafka/bin/kafka-storage.sh format -t c29ha3NvYWtzb2Frc29hZw -c server.properties --ignore-formatted
	exec soak "${common[@]}" -peers "$peers" -data /var/lib/kafka/data -reboot "${REBOOT:-}" \
		-kafka "kafka/bin/kafka-server-start.sh server.properties" kafka
	;;
work)
	exec soak "${common[@]}" -worker /opt/soak/worker -reboot "${REBOOT:-}" work
	;;
control)
	# Each goes on by itself if the other ends.
	(while ! [ -e /var/lib/soak/fed ]; do
		soak "${common[@]}" feed 2>&1 | tee -a /var/lib/soak/feed.log && [ "${PIPESTATUS[0]}" = 0 ] && touch /var/lib/soak/fed
		sleep 2
	done) &
	while ! [ -e /var/lib/soak/finished ]; do
		soak "${common[@]}" check 2>&1 | tee -a /var/lib/soak/check.log || true
		head -1 /var/lib/soak/report.txt 2>/dev/null | grep -qE '^(PASS|FAIL|TOO GENTLE)' && touch /var/lib/soak/finished
		sleep 2
	done
	exec sleep infinity
	;;
esac
