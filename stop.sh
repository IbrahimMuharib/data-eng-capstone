#!/usr/bin/env bash
# Stop the demo. The data stays, so the next start is quick.
cd "$(dirname "$0")" && docker compose stop
