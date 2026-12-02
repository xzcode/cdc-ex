#!/usr/bin/env bash
set -euo pipefail
umask 077
python3 scripts/notifications-smoke.py "$(realpath "$1")"
