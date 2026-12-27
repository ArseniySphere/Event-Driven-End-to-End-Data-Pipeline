#!/usr/bin/env bash

set -Eeuo pipefail

source "$(dirname "$0")/common.sh"

require_docker
require_project_files


dc down

echo
echo "Project stopped."
echo "All persistent data has been preserved."