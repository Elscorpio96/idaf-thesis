FROM apache/hadoop:3.4.3
USER root
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends iproute2 iptables stress-ng && rm -rf /var/lib/apt/lists/*
USER hadoop
