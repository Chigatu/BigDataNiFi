#!/bin/sh
set -eu
cd "$(dirname "$0")"
./compose run --rm --no-deps producer python monitor.py
./compose run --rm --no-deps producer python verify.py
./compose exec -T postgres psql -X -U lab -d lab -v ON_ERROR_STOP=1 -f /sql/03_check.sql
./compose run --rm --no-deps producer python check_reports.py
./compose run --rm --no-deps producer python check_dashboard.py
