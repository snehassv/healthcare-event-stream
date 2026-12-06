"""
Register (or update) the Snowflake sink connector in Kafka Connect.

It reads settings from .env and the private key from keys/, builds the
connector config, and sends it to Kafka Connect's REST API.
Secrets stay on your machine: nothing with the key is written to the repo.

Usage (from the repo root, after `docker compose up -d`):
  python scripts/register_connector.py            # create or update the connector
  python scripts/register_connector.py --status   # only show the status
  python scripts/register_connector.py --dry-run  # print the config (key hidden), send nothing

Only the Python standard library is used, so no pip install is needed.
"""

import argparse
import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CONNECT_URL = "http://localhost:8083"
CONNECTOR_NAME = "snowflake_patient_visits"   # must be a valid Snowflake identifier


def read_env(path):
    """Read KEY=VALUE lines from .env (lines starting with # are skipped)."""
    if not path.exists():
        sys.exit(f"Missing {path}. Run: cp .env.example .env  and fill it in.")
    env = {}
    for line in path.read_text().splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            env[key.strip()] = value.strip()
    return env


def read_private_key(path):
    """The connector wants only the key body: no BEGIN/END lines, no line breaks."""
    if not path.exists():
        sys.exit(f"Missing private key {path}. See Step 3 for the openssl commands.")
    lines = path.read_text().strip().splitlines()
    if "ENCRYPTED" in lines[0]:
        sys.exit("This key is encrypted. Make it with -nocrypt, or add snowflake.private.key.passphrase.")
    return "".join(line for line in lines if not line.startswith("-----"))


def build_config(env):
    return {
        "connector.class": "com.snowflake.kafka.connector.SnowflakeStreamingSinkConnector",
        "tasks.max": "1",
        "topics": "patient-visits",
        # Topic names can't have "-" in Snowflake, so map the topic to our table name.
        "snowflake.topic2table.map": "patient-visits:PATIENT_VISITS",
        "snowflake.url.name": env["SNOWFLAKE_URL"],
        "snowflake.user.name": env["SNOWFLAKE_USER"],
        "snowflake.role.name": env["SNOWFLAKE_ROLE"],
        "snowflake.database.name": env["SNOWFLAKE_DATABASE"],
        "snowflake.schema.name": env["SNOWFLAKE_SCHEMA"],
        "snowflake.private.key": read_private_key(ROOT / env["SNOWFLAKE_PRIVATE_KEY_PATH"]),
        "key.converter": "org.apache.kafka.connect.storage.StringConverter",
        "value.converter": "org.apache.kafka.connect.json.JsonConverter",
        "value.converter.schemas.enable": "false",
        # This is a new v4 setup, not a migration from the old v3 connector.
        "snowflake.streaming.validate.compatibility.with.classic": "false",
    }


def call(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(CONNECT_URL + path, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        text = resp.read().decode()
        return json.loads(text) if text else None


def wait_for_connect(seconds=120):
    """Kafka Connect takes about 30-60 seconds to start."""
    deadline = time.time() + seconds
    while time.time() < deadline:
        try:
            call("GET", "/")
            return
        except (urllib.error.URLError, ConnectionError):
            print("waiting for Kafka Connect on localhost:8083 ...")
            time.sleep(5)
    sys.exit("Kafka Connect did not start. Check: docker compose logs kafka-connect")


def show_status():
    status = call("GET", f"/connectors/{CONNECTOR_NAME}/status")
    print("connector:", status["connector"]["state"])
    for task in status["tasks"]:
        print(f"task {task['id']}:", task["state"])
        if task["state"] == "FAILED":
            # A Java error is long. The useful parts are the first line and the
            # "Caused by" lines, which name the real reason. Skip the "at ..." lines.
            lines = task.get("trace", "").splitlines()
            useful = [lines[0]] + [l for l in lines if l.startswith("Caused by")]
            print("\n".join(useful))


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--status", action="store_true")
    p.add_argument("--dry-run", action="store_true")
    args = p.parse_args()

    if args.status:
        show_status()
        return

    config = build_config(read_env(ROOT / ".env"))

    if args.dry_run:
        safe = dict(config, **{"snowflake.private.key": f"<hidden, {len(config['snowflake.private.key'])} chars>"})
        print(json.dumps(safe, indent=2))
        return

    wait_for_connect()
    plugins = [x["class"] for x in call("GET", "/connector-plugins")]
    if config["connector.class"] not in plugins:
        sys.exit("Snowflake connector plugin not found. Run ./scripts/download_connector.sh "
                 "and then: docker compose restart kafka-connect")

    # PUT .../config creates the connector, or updates it if it already exists.
    call("PUT", f"/connectors/{CONNECTOR_NAME}/config", config)
    print(f"Connector '{CONNECTOR_NAME}' registered. Checking status in 15 seconds...")
    time.sleep(15)
    show_status()


if __name__ == "__main__":
    main()
