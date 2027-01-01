#!/bin/bash
# aws.sh: the long test on six rented machines at Amazon. IT COSTS MONEY.
#
#   aws.sh up        makes everything and starts; asks first
#   aws.sh report    shows the last report, at most five minutes old
#   aws.sh down      removes everything, except the reports with "down keep"
#
# Kafka runs in three availability zones, which are separate data centres. All
# is tagged soak-test, in a network of its own that nothing outside can connect
# to. Every machine deletes itself two hours after the planned end, also if
# nobody is watching.
#
# Settings: HOURS (168), TYPE (m7g.large, must be Arm), AWS_REGION (us-east-1),
# KAFKA_TGZ (a Kafka release on this computer), FLAGS (more flags for soak).
set -eu
here=$(cd "$(dirname "$0")" && pwd)
export AWS_REGION=${AWS_REGION:-us-east-1} AWS_PAGER=""
export AWS_DEFAULT_REGION=$AWS_REGION # the older command line program
hours=${HOURS:-168} type=${TYPE:-m7g.large} image=${IMAGE:-resolve:ssm:/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-arm64}
account=$(aws sts get-caller-identity --query Account --output text)
bucket=soak-test-$account
tags() { echo "ResourceType=$1,Tags=[{Key=Name,Value=soak-test}]"; }
mine="Name=tag:Name,Values=soak-test"
find() { aws ec2 "$1" --filters "$mine" "${@:3}" --query "$2" --output text; }

up() {
	: "${KAFKA_TGZ:?say where the Kafka release is}"
	[ -z "$(find describe-vpcs 'Vpcs[].VpcId')" ] || { echo "there is a test already; see: aws.sh down"; exit 1; }
	read -r -p "Rent six $type machines for $hours hours in $AWS_REGION? Type yes: " answer
	[ "$answer" = yes ] || exit 1
	trap 'echo "That failed halfway. Run: aws.sh down"' ERR

	build=$(mktemp -d)
	(cd "$here/../../.." && CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -o "$build/" ./cmd/soak ./cmd/worker)
	cp "$here/machine.sh" "$build/"
	if [ "$AWS_REGION" = us-east-1 ]; then aws s3api create-bucket --bucket "$bucket" > /dev/null
	else aws s3api create-bucket --bucket "$bucket" --create-bucket-configuration "LocationConstraint=$AWS_REGION" > /dev/null; fi
	aws s3 cp --quiet --recursive "$build" "s3://$bucket/bin/"
	aws s3 cp --quiet "$KAFKA_TGZ" "s3://$bucket/bin/kafka.tgz"

	# The machines may use this bucket and nothing else.
	aws iam create-role --role-name soak-test --assume-role-policy-document '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ec2.amazonaws.com"},"Action":"sts:AssumeRole"}]}' > /dev/null
	aws iam put-role-policy --role-name soak-test --policy-name bucket --policy-document '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject","s3:PutObject","s3:ListBucket"],"Resource":["arn:aws:s3:::'"$bucket"'","arn:aws:s3:::'"$bucket"'/*"]}]}'
	aws iam create-instance-profile --instance-profile-name soak-test > /dev/null
	aws iam add-role-to-instance-profile --instance-profile-name soak-test --role-name soak-test
	sleep "${SETTLE:-15}" # until the other parts of Amazon know the role

	vpc=$(aws ec2 create-vpc --cidr-block 10.77.0.0/16 --tag-specifications "$(tags vpc)" --query Vpc.VpcId --output text)
	gate=$(aws ec2 create-internet-gateway --tag-specifications "$(tags internet-gateway)" --query InternetGateway.InternetGatewayId --output text)
	aws ec2 attach-internet-gateway --vpc-id "$vpc" --internet-gateway-id "$gate"
	table=$(aws ec2 describe-route-tables --filters "Name=vpc-id,Values=$vpc" --query 'RouteTables[0].RouteTableId' --output text)
	aws ec2 create-route --route-table-id "$table" --destination-cidr-block 0.0.0.0/0 --gateway-id "$gate" > /dev/null
	group=$(aws ec2 create-security-group --group-name soak-test --description "only each other" --vpc-id "$vpc" --tag-specifications "$(tags security-group)" --query GroupId --output text)
	aws ec2 authorize-security-group-ingress --group-id "$group" --protocol -1 --source-group "$group" > /dev/null
	# Not every zone has every type.
	zones=$(aws ec2 describe-instance-type-offerings --location-type availability-zone --filters "Name=instance-type,Values=$type" --query 'InstanceTypeOfferings[].Location' --output text | tr '\t' '\n' | sort | head -3)
	[ "$(wc -w <<< "$zones")" = 3 ] || { echo "$type is not in three zones of $AWS_REGION"; false; }
	subnets=() n=0
	for zone in $zones; do
		n=$((n + 1))
		subnets+=("$(aws ec2 create-subnet --vpc-id "$vpc" --cidr-block 10.77.$n.0/24 --availability-zone "$zone" --tag-specifications "$(tags subnet)" --query Subnet.SubnetId --output text)")
	done

	start=$(($(date +%s) + 420))
	for m in "kafka 1 10" "kafka 2 10" "kafka 3 10" "work 1 20" "work 2 20" "control 3 20"; do
		read -r role zone host <<< "$m"
		index=$((zone - 1)); [ "$role" = control ] && index=0
		user_data > "$build/user-data"
		aws ec2 run-instances --image-id "$image" --instance-type "$type" --subnet-id "${subnets[$((zone - 1))]}" --private-ip-address 10.77.$zone.$host \
			--associate-public-ip-address --security-group-ids "$group" --iam-instance-profile Name=soak-test --instance-initiated-shutdown-behavior terminate \
			--metadata-options HttpTokens=required \
			--block-device-mappings 'DeviceName=/dev/xvda,Ebs={VolumeSize=100,VolumeType=gp3,DeleteOnTermination=true}' \
			--tag-specifications "$(tags instance)" "$(tags volume)" --user-data "file://$build/user-data" --query 'Instances[0].InstanceId' --output text
	done
	rm -rf "$build"
	echo "started; the input begins at $(date -d @$start), and the machines delete themselves at $(date -d @$((start + (hours + 2) * 3600)))"
}

# user_data is what a machine does when it is born.
user_data() {
	cat <<U
#!/bin/bash
set -eux
# First of all the end, so that it comes whatever goes wrong below.
cat > /etc/systemd/system/soak-end.service <<S
[Service]
Type=oneshot
ExecStart=/usr/bin/systemctl poweroff
S
cat > /etc/systemd/system/soak-end.timer <<S
[Timer]
OnCalendar=$(date -u -d "@$((start + (hours + 2) * 3600))" '+%F %T') UTC
Persistent=true
[Install]
WantedBy=timers.target
S
systemctl daemon-reload
systemctl enable --now soak-end.timer
dnf install -qy java-21-amazon-corretto-headless iptables-nft
mkdir -p /opt/soak/kafka
aws s3 cp --quiet --recursive s3://$bucket/bin/ /opt/soak/
tar xzf /opt/soak/kafka.tgz -C /opt/soak/kafka --strip-components 1
chmod +x /opt/soak/{soak,worker,machine.sh}
cat > /opt/soak/env <<V
ROLE=$role
INDEX=$index
START=$start
KAFKA="10.77.1.10 10.77.2.10 10.77.3.10"
FLAGS="-hours $hours ${FLAGS:-}"
BUCKET=s3://$bucket
REBOOT="echo 1 > /proc/sys/kernel/sysrq; echo b > /proc/sysrq-trigger"
V
cat > /etc/systemd/system/soak.service <<S
[Unit]
After=network-online.target
Wants=network-online.target
StartLimitIntervalSec=0
[Service]
ExecStart=/opt/soak/machine.sh
Restart=always
RestartSec=2
LimitNOFILE=200000
[Install]
WantedBy=multi-user.target
S
systemctl daemon-reload
systemctl enable --now soak
U
}

down() {
	ids=$(find describe-instances 'Reservations[].Instances[].InstanceId' Name=instance-state-name,Values=pending,running,stopping,stopped)
	if [ -n "$ids" ]; then
		aws ec2 terminate-instances --instance-ids $ids > /dev/null
		aws ec2 wait instance-terminated --instance-ids $ids
	fi
	for vpc in $(find describe-vpcs 'Vpcs[].VpcId'); do
		for g in $(find describe-security-groups 'SecurityGroups[].GroupId'); do aws ec2 delete-security-group --group-id "$g" > /dev/null; done
		for s in $(find describe-subnets 'Subnets[].SubnetId'); do aws ec2 delete-subnet --subnet-id "$s"; done
		for g in $(find describe-internet-gateways 'InternetGateways[].InternetGatewayId'); do
			aws ec2 detach-internet-gateway --internet-gateway-id "$g" --vpc-id "$vpc" 2> /dev/null || true
			aws ec2 delete-internet-gateway --internet-gateway-id "$g"
		done
		aws ec2 delete-vpc --vpc-id "$vpc"
	done
	if aws iam get-role --role-name soak-test > /dev/null 2>&1; then
		aws iam remove-role-from-instance-profile --instance-profile-name soak-test --role-name soak-test 2> /dev/null || true
		aws iam delete-instance-profile --instance-profile-name soak-test 2> /dev/null || true
		aws iam delete-role-policy --role-name soak-test --policy-name bucket 2> /dev/null || true
		aws iam delete-role --role-name soak-test
	fi
	if [ "${1:-}" != keep ]; then aws s3 rb --force "s3://$bucket" > /dev/null 2>&1 || true; fi
	left=$(find describe-instances 'Reservations[].Instances[].InstanceId' Name=instance-state-name,Values=pending,running,stopping,stopped)$(find describe-vpcs 'Vpcs[].VpcId')$(find describe-volumes 'Volumes[].VolumeId')
	[ -z "$left" ] && echo "everything is gone" || { echo "still there: $left"; exit 1; }
}

case ${1:-} in
up) up ;;
report) aws s3 cp "s3://$bucket/report.txt" - ;;
down) down "${2:-}" ;;
*) sed -n '2,/^set/p' "$0" | sed '$d; s/^# \{0,1\}//'; exit 1 ;;
esac
