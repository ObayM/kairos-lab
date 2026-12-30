#!/usr/bin/env bash
# Puts the sessions a nightly saved into saved/, where kairos-core's lab_samples test reads them.
# Usage: ci/samples.sh [run id], the newest finished nightly without one.
set -eu
cd "$(dirname "$0")/.."
case $(uname) in Darwin) target=macos-aarch64 ;; *) target=linux-x86_64 ;; esac
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
# Macs only run on some nights, so the newest nightly may have none.
for run in ${1:-$(gh run list -R ObayM/kairos-lab --workflow lab.yml --event schedule --status completed --limit 7 --json databaseId --jq '.[].databaseId')}; do
  if gh run download "$run" -R ObayM/kairos-lab -p "samples-$target-*" -D "$tmp"; then break; fi
done
[ -n "$(ls "$tmp")" ] || { echo "no nightly has sessions for $target"; exit 1; }
rm -rf saved
mkdir saved
for d in "$tmp"/*/; do cp -R "$d". saved/; done
echo "$(find saved -name run.json | wc -l | tr -d ' ') sessions from run $run"
