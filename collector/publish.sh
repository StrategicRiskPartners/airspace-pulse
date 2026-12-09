#!/usr/bin/env bash
# Publish the aggregate files in ./data as ONE orphan commit on the `data` branch (force-push keeps the repo small).
# Called by collect.py every few sampling windows (batched) and once at the end of a job.
# Needs GITHUB_TOKEN and GITHUB_REPOSITORY in the environment. The token is only passed as an HTTP header, never printed.
set -euo pipefail
cd "${SRP_DATA_DIR:-data}"
rm -rf .git
git init -q -b data
git config user.name "srp-airspace-bot"
git config user.email "srp-airspace-bot@users.noreply.github.com"
git add snapshot.json points.json hourly.json daily.json history.json
[ -f brief.pdf ] && git add brief.pdf
[ -f flow_history.json ] && git add flow_history.json
git commit -q -m "snapshot $(date -u +%FT%TZ)"
auth="$(printf 'x-access-token:%s' "$GITHUB_TOKEN" | base64 -w0)"
git -c "http.extraheader=AUTHORIZATION: basic ${auth}" push -q -f "https://github.com/${GITHUB_REPOSITORY}.git" data:data
echo "published data branch $(git rev-parse --short HEAD)"
