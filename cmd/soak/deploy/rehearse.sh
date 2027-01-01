#!/bin/bash
# rehearse.sh [HOURS [HOUR]]: the long test on one computer, with a container for
# each of the six machines. HOUR is how long an hour of the plan takes, 1m if not
# given. Needs Docker and a Kafka release: KAFKA_TGZ=/path/kafka_2.13-4.4.0.tgz
# With FOUR=1 one container does all but Kafka, as in google.sh.
#
#   docker exec soak-control cat /var/lib/soak/report.txt    how it goes
#   rehearse.sh stop                                         removes everything
set -eu
here=$(cd "$(dirname "$0")" && pwd)
names=(soak-kafka1 soak-kafka2 soak-kafka3 soak-worker1 soak-worker2 soak-control)
docker rm -fv "${names[@]}" > /dev/null 2>&1 || true
docker network rm soak > /dev/null 2>&1 || true
[ "${1:-}" = stop ] && exit
hours=${1:-30} hour=${2:-1m}

build=$(mktemp -d)
trap 'rm -rf "$build"' EXIT
(cd "$here/../../.." && CGO_ENABLED=0 GOOS=linux go build -o "$build/" ./cmd/soak ./cmd/worker)
mkdir "$build/kafka"
tar xzf "$KAFKA_TGZ" -C "$build/kafka" --strip-components 1
cp "$here/machine.sh" "$here/Dockerfile" "$build/"
docker build -q -t soak ${BUILD_ARGS:-} "$build" > /dev/null

docker network create --subnet 10.77.0.0/16 soak > /dev/null
start=$(($(date +%s) + 40))
run() { # name, address, index, roles
	local name=$1 address=$2 index=$3 role command=
	shift 3
	for role; do command+="(while :; do /opt/soak/machine.sh /opt/soak/env-$role; [ $role = control ] || pkill -9 -x worker; sleep 2; done) & "; done
	[ $# -gt 1 ] && command+=wait || command="exec /opt/soak/machine.sh /opt/soak/env-$1"
	docker create -q --name "$name" --hostname "$name" --network soak --ip "$address" --cap-add NET_ADMIN --restart always soak bash -c "$command" > /dev/null
	for role; do
		cat > "$build/env" <<V
ROLE=$role
INDEX=$index
START=$start
KAFKA="10.77.1.10 10.77.2.10 10.77.3.10"
HEAP=1g
FLAGS="-machines $machines -hour $hour -hours $hours -recover 90s -cut 15s ${FLAGS:-}"
V
		docker cp -q "$build/env" "$name:/opt/soak/env-$role"
	done
	docker start "$name" > /dev/null
}
[ -n "${FOUR:-}" ] && machines=1 || machines=2
for i in 1 2 3; do run soak-kafka$i 10.77.$i.10 $((i - 1)) kafka; done
if [ $machines = 1 ]; then run soak-control 10.77.3.20 0 work control; else
	for i in 1 2; do run soak-worker$i 10.77.$i.20 $((i - 1)) work; done
	run soak-control 10.77.3.20 0 control
fi
echo "started; the input begins at $(date -d @$start +%T) and ends after $hours times $hour"
