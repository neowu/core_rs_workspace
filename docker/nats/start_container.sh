#!/bin/sh
cd "$(dirname "$0")" || exit 1

container run -d --rm --name nats \
    -v ./conf/nats-server.conf:/etc/nats/nats-server.conf:ro \
    nats:2.15.3-alpine --config=/etc/nats/nats-server.conf
