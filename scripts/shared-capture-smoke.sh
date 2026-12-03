#!/usr/bin/env bash
set -euo pipefail
umask 077
python3 scripts/shared-capture-smoke.py "$(realpath "$1")"
