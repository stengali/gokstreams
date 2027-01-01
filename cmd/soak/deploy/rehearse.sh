#!/bin/bash
# rehearse.sh [HOURS [HOUR]]: the long test on one computer, with a container for
# each of the six machines. HOUR is how long an hour of the plan takes, 1m if not
# given. Needs Docker and a Kafka release: KAFKA_TGZ=/path/kafka_2.13-4.4.0.tgz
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
run() { # name, address, role, index
	docker create -q --name "$1" --hostname "$1" --network soak --ip "$2" --cap-add NET_ADMIN --restart always soak > /dev/null
	cat > "$build/env" <<V
ROLE=$3
INDEX=$4
START=$start
KAFKA="10.77.1.10 10.77.2.10 10.77.3.10"
HEAP=1g
FLAGS="-hour $hour -hours $hours -recover 90s -cut 15s ${FLAGS:-}"
V
	docker cp -q "$build/env" "$1:/opt/soak/env"
	docker start "$1" > /dev/null
}
for i in 1 2 3; do run soak-kafka$i 10.77.$i.10 kafka $((i - 1)); done
for i in 1 2; do run soak-worker$i 10.77.$i.20 work $((i - 1)); done
run soak-control 10.77.3.20 control 0
echo "started; the input begins at $(date -d @$start +%T) and ends after $hours times $hour"
