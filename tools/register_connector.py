"""Register/update the Debezium connector from a template with env-var placeholders."""
from __future__ import annotations

import json
import os
import re
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

TEMPLATE = Path(__file__).resolve().parents[1] / "debezium" / "connectors" / "commerce-postgres.json"
CONNECTOR_NAME = "commerce-postgres"
_PLACEHOLDER = re.compile(r"\$\{([A-Z0-9_]+)\}")


def render(template_text: str, env: dict[str, str]) -> dict:
    missing = sorted({m for m in _PLACEHOLDER.findall(template_text) if not env.get(m)})
    if missing:
        raise KeyError(f"missing environment variables for connector config: {missing}")
    rendered = _PLACEHOLDER.sub(lambda m: env[m.group(1)], template_text)
    return json.loads(rendered)


def put_config(connect_url: str, config: dict, attempts: int = 60) -> dict:
    url = f"{connect_url.rstrip('/')}/connectors/{CONNECTOR_NAME}/config"
    data = json.dumps(config).encode()
    last: Exception | None = None
    for _ in range(attempts):
        req = urllib.request.Request(url, data=data, method="PUT", headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                return json.loads(resp.read())
        except (urllib.error.URLError, ConnectionError) as exc:
            last = exc
            time.sleep(3)
    raise RuntimeError(f"Kafka Connect not reachable at {connect_url}: {last}")


def main() -> int:
    config = render(TEMPLATE.read_text(), dict(os.environ))
    result = put_config(os.environ.get("CONNECT_URL", "http://connect:8083"), config)
    safe = {k: ("***" if "password" in k else v) for k, v in result.get("config", {}).items()}
    print(json.dumps({"name": result.get("name"), "config": safe}, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
