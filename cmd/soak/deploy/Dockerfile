FROM ubuntu:24.04
RUN apt-get update -q && apt-get install -qy --no-install-recommends openjdk-21-jre-headless iptables procps
COPY . /opt/soak/
CMD ["/opt/soak/machine.sh"]
