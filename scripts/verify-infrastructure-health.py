"""Verify Actuator health against a temporary Docker Compose stack.

Start Kafka, PostgreSQL, Redis, and the packaged Spring Boot app. Check
that /actuator/health returns HTTP 200 with all three dependencies UP.
Stop each dependency in turn and expect HTTP 503 with only that dependency
DOWN, then restart it and expect HTTP 200 again.

Each check polls to allow time for startup or recovery. A failed check
fails the CI job. The app, test containers, and test volumes are cleaned
up even when a check fails.
"""

import json
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parents[1]
JAR = ROOT / "services/market-data-service/target/market-data-service-0.0.1-SNAPSHOT.jar"
HEALTH_URL = "http://127.0.0.1:18080/actuator/health"
COMPONENTS = {"kafka": "kafka", "postgres": "db", "redis": "redis"}


def expect_health(app, down=None):
    """Wait for the expected HTTP status and dependency states after a Compose change."""
    expected_status = "DOWN" if down else "UP"
    expected_code = 503 if down else 200
    expected_components = {
        component: "DOWN" if component == down else "UP"
        for component in COMPONENTS.values()
    }
    deadline = time.monotonic() + 90
    observed = "no response"

    while time.monotonic() < deadline:
        if app.poll() is not None:
            raise RuntimeError(f"Spring Boot exited with status {app.returncode}")
        try:
            try:
                response = urlopen(HEALTH_URL, timeout=8)
            except HTTPError as error:
                response = error
            with response:
                code = response.code
                health = json.load(response)
        except (URLError, TimeoutError):
            time.sleep(2)
            continue

        components = {
            name: health.get("components", {}).get(name, {}).get("status")
            for name in expected_components
        }
        observed = f"HTTP {code} {health.get('status')} {components}"
        if (code, health.get("status"), components) == (
            expected_code, expected_status, expected_components
        ):
            print(observed, flush=True)
            return
        time.sleep(2)

    raise AssertionError(
        f"Expected HTTP {expected_code} {expected_status} {expected_components}; "
        f"last observed {observed}"
    )


def main():
    """Exercise outages against a disposable Compose project and clean up its volumes."""
    if not JAR.is_file():
        raise SystemExit(f"Build the service before running this check: {JAR}")

    password = secrets.token_hex(24)
    env = {**os.environ, "POSTGRES_PASSWORD": password, "SPRING_DATASOURCE_PASSWORD": password}
    project = f"tickerforge-health-{secrets.token_hex(4)}"

    def compose(*args):
        subprocess.run(
            ["docker", "compose", "--project-name", project, *args],
            cwd=ROOT, env=env, check=True,
        )

    with tempfile.TemporaryFile(mode="w+t") as app_log:
        app = None
        try:
            compose("up", "-d", "--wait", "--wait-timeout", "180")
            app = subprocess.Popen(
                ["java", "-jar", str(JAR), "--server.port=18080"],
                cwd=ROOT, env=env, stdout=app_log, stderr=subprocess.STDOUT,
            )
            expect_health(app)
            for service, component in COMPONENTS.items():
                compose("stop", service)
                expect_health(app, down=component)
                compose("start", service)
                expect_health(app)
        except Exception:
            app_log.seek(0)
            print(app_log.read()[-8000:].replace(password, "[redacted]"), flush=True)
            raise
        finally:
            if app is not None and app.poll() is None:
                app.terminate()
                try:
                    app.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    app.kill()
                    app.wait()
            compose("down", "--volumes")


if __name__ == "__main__":
    main()
