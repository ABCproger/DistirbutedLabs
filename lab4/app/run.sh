#!/bin/sh
exec java ${JAVA_OPTS} -cp "/app/app.jar:/app/lib/*" "$@"
