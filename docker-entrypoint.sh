#!/bin/sh
# Listen on every interface inside the container. Platforms that inject PORT
# get it honoured; otherwise the relay binds 8080, the port the image exposes
# and the port the deployment publishes.
: "${MENURA_LISTEN:=0.0.0.0:${PORT:-8080}}"
export MENURA_LISTEN
exec /usr/local/bin/menura-server
