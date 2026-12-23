#!/bin/sh
# timeout closes a connection idle for 1s, user tester requires a password, both for valkey_test
container run -d --rm --name valkey --memory 512m \
    valkey/valkey:9 valkey-server --save "" --appendonly no \
    --timeout 1 --user tester on ">secret" "~*" "+@all"
