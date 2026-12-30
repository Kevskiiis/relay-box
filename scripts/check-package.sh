#!/bin/sh
set -eu

checkout=$(pwd)
smoke=$(mktemp -d)
uv build --out-dir "$smoke/dist"
uv venv --python 3.12 "$smoke/venv"
uv export --locked --no-dev --no-emit-project --output-file "$smoke/runtime.txt" >/dev/null
uv pip sync --python "$smoke/venv/bin/python" "$smoke/runtime.txt"
uv pip install --no-deps --python "$smoke/venv/bin/python" "$smoke"/dist/*.whl
cp "$checkout/scripts/smoke_api.py" "$smoke/smoke_api.py"
cd "$smoke"
"$smoke/venv/bin/python" smoke_api.py
"$smoke/venv/bin/relay-cli" --help >/dev/null
"$smoke/venv/bin/relay-migrate" --help >/dev/null
"$smoke/venv/bin/python" -c "import relay_box.apps.api, relay_box.apps.publisher, relay_box.apps.worker, relay_box.apps.migrate"
