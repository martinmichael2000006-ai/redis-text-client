#!/bin/sh
cd "$(dirname "$0")" && exec go run ./cmd/gui "$@"
