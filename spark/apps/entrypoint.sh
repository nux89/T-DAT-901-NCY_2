#!/bin/bash
pip3 install --no-cache-dir influxdb-client
exec "$@"
