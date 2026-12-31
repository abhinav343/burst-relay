#!/bin/sh
# Puts the public page together in site/. The fonts live with the relay's page.
set -eu
cd "$(dirname "$0")/.."
mkdir -p site/fonts
cp internal/web/static/fonts/* site/fonts/
