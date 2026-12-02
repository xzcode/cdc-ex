#!/usr/bin/env bash
set -euo pipefail
umask 077
python3 scripts/structure-smoke.py "$(realpath "$1")"
