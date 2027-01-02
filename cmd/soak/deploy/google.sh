#!/bin/bash
# google.sh: the long test on four machines at Google Cloud, sized to fit a free
# trial. WITHOUT A TRIAL IT COSTS MONEY, roughly 60 dollars a week.
# Meant for Cloud Shell, which has all it needs:
#
#   git clone -q https://github.com/stengali/gokstreams && gokstreams/cmd/soak/deploy/google.sh up
#
#   google.sh up        makes everything and starts; asks first
#   google.sh again     starts over with the code as it is now; asks first
#   google.sh report    shows the last report, at most five minutes old
#   google.sh down      removes everything
#
# Kafka runs on three machines in three zones, which are separate data centres.
# The fourth runs the workers, the writer and the checker, so what happens to a
# whole worker machine happens to all workers at once, but not to the machine.
# Nothing outside can connect to the machines. Google itself deletes them two
# hours after the planned end. The report, which is only counts, can be read by
# anyone who has its address; the logs cannot.
#
# Settings: HOURS (168), REGION (us-central1), TYPE (e2-standard-2), RATE (2000
# records a second), PROJECT (the current one).
set -eu
here=$(cd "$(dirname "$0")" && pwd)
hours=${HOURS:-168} region=${REGION:-us-central1} type=${TYPE:-e2-standard-2} kafka=kafka_2.13-4.4.0
project=${PROJECT:-$(gcloud config get-value project 2> /dev/null)}
[ -n "$project" ] || { echo "choose a project first: gcloud config set project NAME"; exit 1; }
export CLOUDSDK_CORE_PROJECT=$project CLOUDSDK_CORE_DISABLE_PROMPTS=1
bucket=gs://soak-test-$project public=gs://soak-report-$project account=soak-test@$project.iam.gserviceaccount.com
machines=(soak-kafka1 soak-kafka2 soak-kafka3 soak-workers)
existing() { gcloud compute instances list --filter 'name~^soak-' --format 'value(name,zone.basename())'; }

# up makes everything; with "again" as its argument only the machines are new.
up() {
	local again=${1:-}
	command -v go > /dev/null || { echo "this needs Go"; exit 1; }
	gcloud services enable compute.googleapis.com storage.googleapis.com iam.googleapis.com
	[ -n "$again" ] || [ -z "$(existing)" ] || { echo "there is a test already; see: google.sh again, google.sh down"; exit 1; }
	[ -z "$again" ] || echo "This deletes the machines of the test that is there, with all they hold."
	read -r -p "Start four $type machines in $region for $hours hours, in project $project? Type yes: " answer
	[ "$answer" = yes ] || exit 1
	trap 'echo "That failed halfway. Run: $0 down"' ERR

	build=$(mktemp -d)
	(cd "$here/../../.." && CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o "$build/" ./cmd/soak ./cmd/worker)
	cp "$here/machine.sh" "$build/"
	if [ -n "${KAFKA_TGZ:-}" ]; then cp "$KAFKA_TGZ" "$build/kafka.tgz"; else
		curl -fsS "https://archive.apache.org/dist/kafka/4.4.0/$kafka.tgz" -o "$build/kafka.tgz"
		want=$(curl -fsS "https://archive.apache.org/dist/kafka/4.4.0/$kafka.tgz.sha512" | tr -d ' \n' | sed 's/.*://' | tr A-F a-f)
		[ "$(sha512sum < "$build/kafka.tgz" | cut -d' ' -f1)" = "$want" ] || { echo "the Kafka download is damaged"; false; }
	fi

	if [ -n "$again" ]; then
		remove_machines
		gcloud storage mv --quiet "$bucket/logs" "$bucket/logs-before-$(date +%s)" > /dev/null 2>&1 || true
		gcloud storage mv --quiet "$public/report.txt" "$public/report-before-$(date +%s).txt" > /dev/null 2>&1 || true
		gcloud storage cp --quiet "$build"/* "$bucket/bin/"
	else
		surroundings
	fi

	read -r -a zones <<< "$(gcloud compute zones list --filter "region:$region AND status=UP" --format 'value(name)' | head -3 | tr '\n' ' ')"
	[ ${#zones[@]} = 3 ] || { echo "$region does not have three zones"; false; }

	start=$(($(date +%s) + 420))
	stop=$(date -u -d "@$((start + (hours + 2) * 3600))" +%FT%TZ)
	for i in 0 1 2 3; do
		startup "$i" > "$build/startup"
		gcloud compute instances create "${machines[$i]}" --zone "${zones[$((i % 3))]}" --machine-type "$type" \
			--subnet soak --private-network-ip 10.77.0.1$i --service-account "$account" --scopes cloud-platform \
			--image-family debian-12 --image-project debian-cloud --boot-disk-size 50GB --boot-disk-type pd-balanced \
			--termination-time "$stop" --instance-termination-action DELETE \
			--metadata-from-file "startup-script=$build/startup" --quiet
	done
	rm -rf "$build"
	echo
	echo "Started. The input begins at $(date -d "@$start"), and Google deletes the machines at $stop."
	echo "The report, from about ten minutes after that on: https://storage.googleapis.com/${public#gs://}/report.txt"
}

# surroundings makes all but the machines.
surroundings() {
	gcloud storage buckets create "$bucket" --location "$region" --uniform-bucket-level-access --quiet
	gcloud storage buckets create "$public" --location "$region" --uniform-bucket-level-access --quiet
	gcloud storage buckets add-iam-policy-binding "$public" --member allUsers --role roles/storage.objectViewer > /dev/null
	gcloud storage cp --quiet "$build"/* "$bucket/bin/"
	# The machines may use these two buckets and nothing else.
	gcloud iam service-accounts create soak-test --quiet
	for b in "$bucket" "$public"; do
		n=0 # a new account is not known everywhere at once
		until gcloud storage buckets add-iam-policy-binding "$b" --member "serviceAccount:$account" --role roles/storage.objectAdmin > /dev/null; do
			n=$((n + 1)); [ $n -lt 8 ] || { echo "could not let the machines use $b"; false; }
			sleep "${SETTLE:-10}"
		done
	done

	gcloud compute networks create soak --subnet-mode custom --quiet
	gcloud compute networks subnets create soak --network soak --region "$region" --range 10.77.0.0/24 --quiet
	gcloud compute firewall-rules create soak-inside --network soak --allow tcp,udp,icmp --source-ranges 10.77.0.0/24 --quiet
}

remove_machines() {
	existing | while read -r name zone; do gcloud compute instances delete "$name" --zone "$zone" --quiet < /dev/null; done
}

# startup is what a machine does every time it starts.
startup() {
	cat <<U
#!/bin/bash
set -eux
if [ ! -e /opt/soak/ready ]; then
	export DEBIAN_FRONTEND=noninteractive
	for try in 1 2 3 4 5; do apt-get update -q && apt-get install -qy openjdk-17-jre-headless iptables && break; sleep 10; done
	mkdir -p /opt/soak/kafka
	gcloud storage cp --quiet "$bucket/bin/*" /opt/soak/
	tar xzf /opt/soak/kafka.tgz -C /opt/soak/kafka --strip-components 1
	chmod +x /opt/soak/soak /opt/soak/worker /opt/soak/machine.sh
	cat > /etc/systemd/system/soak@.service <<S
[Unit]
After=network-online.target
StartLimitIntervalSec=0
[Service]
ExecStart=/opt/soak/machine.sh /opt/soak/env-%i
Restart=always
RestartSec=2
LimitNOFILE=200000
S
	systemctl daemon-reload
fi
U
	if [ "$1" -lt 3 ]; then
		role_env kafka "$1" 'echo 1 > /proc/sys/kernel/sysrq; echo b > /proc/sysrq-trigger'
	else
		role_env work 0 ""
		role_env control 0 ""
	fi
	echo "touch /opt/soak/ready"
}

role_env() { # role, index, how to restart the machine
	cat <<U
cat > /opt/soak/env-$1 <<V
ROLE=$1
INDEX=$2
START=$start
KAFKA="10.77.0.10 10.77.0.11 10.77.0.12"
FLAGS="-hours $hours -machines 1 -rate ${RATE:-2000} ${FLAGS:-}"
BUCKET=$bucket
REPORT=$public
REBOOT="$3"
V
systemctl start soak@$1
U
}

down() {
	remove_machines
	gcloud compute firewall-rules delete soak-inside --quiet 2> /dev/null || true
	gcloud compute networks subnets delete soak --region "$region" --quiet 2> /dev/null || true
	gcloud compute networks delete soak --quiet 2> /dev/null || true
	gcloud iam service-accounts delete "$account" --quiet 2> /dev/null || true
	gcloud storage rm --recursive "$bucket" "$public" --quiet > /dev/null 2>&1 || true
	left=$(existing; gcloud compute networks list --filter name=soak --format 'value(name)'; gcloud compute disks list --filter 'name~^soak-' --format 'value(name)')
	[ -z "$left" ] && echo "everything is gone" || { echo "still there: $left"; exit 1; }
}

case ${1:-} in
up) up ;;
again) up again ;;
report) gcloud storage cat "$public/report.txt" ;;
down) down ;;
*) sed -n '2,/^set/p' "$0" | sed '$d; s/^# \{0,1\}//'; exit 1 ;;
esac
