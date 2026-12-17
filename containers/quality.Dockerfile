FROM ghcr.io/cpeter1207/rpt-advanced-quality-debian13:latest
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
      coturn iproute2 libssl-dev libopus0 libspeexdsp1 \
    && apt-get clean
