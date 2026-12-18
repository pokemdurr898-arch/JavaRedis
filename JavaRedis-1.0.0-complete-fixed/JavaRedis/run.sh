#!/usr/bin/env sh
set -eu
exec java -jar "$(dirname "$0")/release/javaredis-1.0.0.jar" "$@"
