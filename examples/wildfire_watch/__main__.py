"""Run a Wildfire Watch stage against the shared stack.

    uv run poe setup-wildfire        # config topic + three data topics + ClickHouse schema
    uv run poe request-wildfire …    # curate a watch region (validated); see request.py
    uv run poe run-wildfire-ingest   # stage 1: poll both VIIRS birds -> wildfire-detections
    uv run poe run-wildfire-tracker  # stage 2: cluster detections -> wildfire-status / wildfire-events

Each target selects a stage by name (``python -m examples.wildfire_watch <stage>``) and runs it
through the shared ``examples._runner``. The demo constants live here, in the ops caller. The
``metrics_port``s match the fires targets in ``prometheus/prometheus.yml``.

**The credential rides encrypted on a config topic.** The ingest stage needs NASA's FIRMS
MAP_KEY. ``request-wildfire key`` writes it to ``wildfire-credentials`` as an ``ENCRYPTED(STR)``
attribute, and the stage decrypts it on read with the process keyring — the ``the_movie_database``
pattern. What this ops caller injects is therefore the **keyring** (``_runner.run(keyring=...)``),
loaded by ``examples._setup.load_keyring``; it reads only the keyring *path* from the environment
(``FLECHTWERK_KEYRING``). Key material never enters a stage module or a topic in the clear, and the
stages touch no ``os.environ``. The keyring is loaded lazily, per stage, so ``run-wildfire-tracker``
needs none.

**The key is part of every FIRMS URL** (``/api/area/csv/<MAP_KEY>/…``), so httpx's INFO request
log would print it on every poll. ``_run_ingest`` raises the ``httpx`` logger to WARNING —
encrypting a secret on the topic and then logging it in plaintext would defeat the point. An
HTTP *error* still names the URL in its exception (let it crash), which is worth knowing before
you paste a traceback.
"""
import logging
from datetime import timedelta

from examples._runner import dispatch, run
from examples._setup import load_keyring

from .ingest import stage as ingest_stage
from .tracker import stage as tracker_stage

POLL_INTERVAL = timedelta(minutes=1)
"""How often the runner *checks* each region — so how late a due poll may start.

Not how often FIRMS is polled: that is ``ingest.POLL_EVERY`` (15 minutes, set by NASA's quota),
kept per region in the stage's state so that a restart waits out the rest of the interval
instead of firing a fresh round. A region that is not due costs one state read and no request,
so checking every minute is free."""


def _run_ingest() -> None:
    logging.getLogger("httpx").setLevel(logging.WARNING)  # its request log would print the MAP_KEY
    run(ingest_stage, application_id="wildfire-ingest", client_id="wildfire-ingest-0",
        metrics_port=9120, poll_interval=POLL_INTERVAL, keyring=load_keyring())


if __name__ == "__main__":
    dispatch({
        "ingest": _run_ingest,  # the only stage that needs the keyring
        "tracker": lambda: run(tracker_stage, application_id="wildfire-tracker",
                               client_id="wildfire-tracker-0", metrics_port=9121),
    })
