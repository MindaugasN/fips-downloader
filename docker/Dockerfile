# `source`: a FIPS node serving the episode. `demo`: a FIPS node that fetches it.
FROM debian:trixie-slim AS fips-amd64
# The build fails if a single byte of a download differs.
ADD --checksum=sha256:fd22c75ab4a7a4334dfe9a0a5535fabdf6cfffcbecdcd795ea16ea44f25d6970 \
    https://github.com/jmcorgan/fips/releases/download/v0.5.3/fips-0.5.3-linux-x86_64.tar.gz /fips.tar.gz

FROM debian:trixie-slim AS fips-arm64
ADD --checksum=sha256:81514d916ce07c7a52bbaeac0ac5a6ee0d9c7931bca0c8cba37681b9723ea4f5 \
    https://github.com/jmcorgan/fips/releases/download/v0.5.3/fips-0.5.3-linux-aarch64.tar.gz /fips.tar.gz

ARG TARGETARCH
FROM fips-${TARGETARCH} AS fips
RUN tar -xzf /fips.tar.gz -C /usr/local/bin --strip-components=1 --wildcards '*/fips' '*/fipsctl'

FROM debian:trixie-slim AS node
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 libdbus-1-3 curl ca-certificates \
 && rm -rf /var/lib/apt/lists/*
COPY --from=fips /usr/local/bin/fips /usr/local/bin/fipsctl /usr/local/bin/
COPY swarm.py /srv/

FROM node AS source
ADD --checksum=sha256:30666a178bbf95e04642d889fa7defabd5d0f97704015f60ee33e975d9f48880 \
    https://haven.dergigi.com/30666a178bbf95e04642d889fa7defabd5d0f97704015f60ee33e975d9f48880.m4a /srv/content
COPY docker/source.fips.yaml /etc/fips/fips.yaml
COPY docker/source.sh docker/liar.py /srv/
ENTRYPOINT ["sh", "/srv/source.sh"]

FROM node AS demo
ENV PYTHONUNBUFFERED=1
COPY docker/fetcher.fips.yaml /etc/fips/fips.yaml
COPY docker/demo.py docker/live.py docker/nostr.py /srv/
ENTRYPOINT ["python3", "/srv/demo.py"]
