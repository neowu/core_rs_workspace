#!/bin/sh
container run -d --rm --name valkey --memory 512m \
    valkey/valkey:9 valkey-server --save "" --appendonly no
