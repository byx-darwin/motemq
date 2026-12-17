"""Launch local MoteMQ with an optional MQTT device listener. Never print credentials."""
import json
import os
from pathlib import Path
import secrets
import signal
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
BIN = Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target")) / "debug"
CONFIG = ROOT / ".local" / "dev.json"
ADMIN = "MOTEMQ_ADMIN_PASSWORD"
MQTT = "MOTEMQ_MQTT_PASSWORD"
STATUS = "MOTEMQ_STATUS_TOKEN"


def config(create):
    if create and not CONFIG.exists():
        CONFIG.parent.mkdir(mode=0o700, exist_ok=True)
        fd = os.open(CONFIG, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w") as file:
            json.dump({key: secrets.token_hex(24) for key in (ADMIN, MQTT, STATUS)}, file, indent=2)
            file.write("\n")
    if not CONFIG.is_file() or CONFIG.is_symlink() or CONFIG.stat().st_mode & 0o077:
        sys.exit("Missing or unsafe .local/dev.json. Start with make dev and use mode 0600.")
    values = json.loads(CONFIG.read_text())
    if len({values[key] for key in (ADMIN, MQTT, STATUS)}) != 3:
        sys.exit("Use separate credentials for admin, MQTT and status.")
    return values


def run():
    command = sys.argv[1]
    values = config(command != "status")
    common = {key: os.environ[key] for key in ("HOME", "PATH", "MOTEMQ_STATUS_PORT") if key in os.environ}
    common[STATUS] = values[STATUS]
    if command == "status":
        return subprocess.call([BIN / "motemqctl", "status"], env=common, cwd=ROOT)
    # Forward unknown listener settings too so a typo cannot silently change policy.
    listeners = {key: value for key, value in os.environ.items()
                 if key == "MOTEMQ_WEBHOOKS" or key.startswith(("MOTEMQ_DEVICE", "MOTEMQ_TLS", "MOTEMQ_WS", "MOTEMQ_TCP", "MOTEMQ_SERVER_KEEP", "MOTEMQ_LIMIT", "MOTEMQ_ALARM_QUIET_SECONDS"))}
    default_port = "8883" if listeners.get("MOTEMQ_TLS_MODE") in ("server", "mutual") else "1883"
    api, mqtt = os.getenv("MOTEMQ_API_PORT", "18083"), os.getenv("MOTEMQ_MQTT_PORT", default_port)
    ports = [api, mqtt, common.get("MOTEMQ_STATUS_PORT", "18884")]
    ports.extend(listeners[key] for key in ("MOTEMQ_TCP_PORT", "MOTEMQ_WS_PORT", "MOTEMQ_WSS_PORT")
                 if key in listeners)
    if any(not port.isascii() or not port.isdecimal() or len(port) > 5 or not 1 <= int(port) <= 65535
           for port in ports):
        sys.exit("Use port numbers between 1 and 65535.")
    if len(set(map(int, ports))) != len(ports):
        sys.exit("Choose distinct MQTT, WebSocket, API and status ports.")
    data = os.getenv("MOTEMQ_DATA_DIR", str(ROOT / ".local" / "broker"))
    processes = {}
    commands = {
        "broker": ([BIN / "motemq-broker"], {**listeners, "MOTEMQ_DATA_DIR": data,
                   "MOTEMQ_MQTT_PORT": mqtt, "MOTEMQ_API_PORT": api, MQTT: values[MQTT]}),
        "server": ([BIN / "motemq-server", "serve"], {"MOTEMQ_API_PORT": api, ADMIN: values[ADMIN],
                   "MOTEMQ_ALLOW_RULE_READ": os.getenv("MOTEMQ_ALLOW_RULE_READ", "0"),
                   "MOTEMQ_ALLOW_RULE_WRITE": os.getenv("MOTEMQ_ALLOW_RULE_WRITE", "0"),
                   "MOTEMQ_DATA_DIR": data, "MOTEMQ_ALLOW_CLIENT_KICK": os.getenv("MOTEMQ_ALLOW_CLIENT_KICK", "0"),
                   "MOTEMQ_ALLOW_SUBSCRIPTION_WRITE": os.getenv("MOTEMQ_ALLOW_SUBSCRIPTION_WRITE", "0"),
                   "MOTEMQ_ALLOW_MQTT_AUTH_WRITE": os.getenv("MOTEMQ_ALLOW_MQTT_AUTH_WRITE", "0"),
                   "MOTEMQ_ALLOW_DIAGNOSTIC": os.getenv("MOTEMQ_ALLOW_DIAGNOSTIC", "0"),
                   "MOTEMQ_ALLOW_MQTT_AUTH_READ": os.getenv("MOTEMQ_ALLOW_MQTT_AUTH_READ", "0"),
                   "MOTEMQ_ALLOW_RETAINED_READ": os.getenv("MOTEMQ_ALLOW_RETAINED_READ", "0"),
                   "MOTEMQ_ALLOW_RETAINED_WRITE": os.getenv("MOTEMQ_ALLOW_RETAINED_WRITE", "0")}),
    }
    try:
        for name, (args, variables) in commands.items():
            if command in ("run", name):
                processes[name] = subprocess.Popen(args, cwd=ROOT, env={**common, **variables})
        if "server" in processes:
            print(f"Console http://127.0.0.1:{api} · admin · credentials in .local/dev.json", flush=True)
        # Only an explicit stop of the launcher should take down both processes.
        result = 0
        while processes:
            for name, child in list(processes.items()):
                code = child.poll()
                if code is not None:
                    result = result or code
                    del processes[name]
                    if processes:
                        print(f"{name} exited ({code}). Restart it separately with make run-{name}.",
                              file=sys.stderr, flush=True)
            time.sleep(.2)
        return result
    except KeyboardInterrupt:
        return 0
    finally:
        for child in processes.values():
            if child.poll() is None:
                child.terminate()
        for child in processes.values():
            try:
                child.wait(timeout=5)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()


if __name__ == "__main__":
    if sys.argv[1:] not in (["run"], ["status"], ["server"], ["broker"]):
        sys.exit("usage: dev.py run|status|server|broker")
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    sys.exit(run())
