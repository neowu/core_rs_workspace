#!/bin/sh
container run -d --rm --name postgres \
    -e POSTGRES_PASSWORD=postgres \
    postgres:18
