#!/usr/bin/env bash
#
# audio-share launcher
# Creates a virtualenv (first run), installs deps, and starts the server.
# All arguments are forwarded to server.py.
#
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VENV="$HERE/.venv"
PY="$VENV/bin/python"

# --- pick a python interpreter -------------------------------------------------
PYTHON_BIN=""
for cand in python3.12 python3.11 python3.10 python3; do
  if command -v "$cand" >/dev/null 2>&1; then
    PYTHON_BIN="$cand"
    break
  fi
done

if [ -z "$PYTHON_BIN" ]; then
  echo "error: no python3 interpreter found. Install with: sudo apt install python3 python3-venv" >&2
  exit 1
fi

# --- virtualenv bootstrap ------------------------------------------------------
if [ ! -x "$PY" ]; then
  echo "==> creating virtualenv in .venv"
  if ! "$PYTHON_BIN" -m venv "$VENV" 2>/dev/null; then
    echo "error: could not create venv. On Ubuntu run: sudo apt install python3-venv" >&2
    exit 1
  fi
  echo "==> installing dependencies"
  "$PY" -m pip install --quiet --upgrade pip
  "$PY" -m pip install --quiet -r "$HERE/requirements.txt"
  echo "==> dependencies installed"
fi

# --- system dependency check ---------------------------------------------------
if ! command -v pactl >/dev/null 2>&1; then
  echo "warning: pactl not found. Install with: sudo apt install pulseaudio-utils" >&2
fi
if ! command -v parec >/dev/null 2>&1 && ! command -v pacat >/dev/null 2>&1; then
  echo "warning: no capture backend found. Install with: sudo apt install pulseaudio-utils" >&2
fi

# --- run ------------------------------------------------------------------------
exec "$PY" "$HERE/server.py" "$@"
