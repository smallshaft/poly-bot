#!/usr/bin/env bash
# Keeps the book recorder alive: restarts it if it crashes.
# Run on an always-on machine:  nohup scripts/run_recorder.sh > /dev/null 2>&1 &
cd "$(dirname "$0")/.."
while true; do
  python3 -m polybot.cli record-books "$@" || true
  echo "$(date -u) recorder exited; restarting in 10s" >> data/logs/recorder-supervisor.log
  sleep 10
done
