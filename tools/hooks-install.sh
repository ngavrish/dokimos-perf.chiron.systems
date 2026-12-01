#!/bin/sh
set -e
root=$(git rev-parse --show-toplevel)
cd "$root"
chmod +x .githooks/* 2>/dev/null || true
git config core.hooksPath .githooks
echo "hooks: core.hooksPath -> .githooks"
