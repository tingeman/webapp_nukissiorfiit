"""Entry point of webapp_nuki (``gunicorn app:server``): the Flask server, the Dash page
(app/v2/) mounted on it at /app/nuki/, and the v3 page under construction (app/v3/) at
/app/nuki/v3/. Both pages share one API client (one metadata cache and one parallel cap per
process)."""
import logging
import os

from flask import Flask

from config import settings

DEBUG = settings.DEBUG

# set up logging to console
if DEBUG:
    logging.basicConfig(level=logging.DEBUG, force=True)
else:
    logging.basicConfig(level=logging.INFO, force=True)
logger = logging.getLogger(__name__)

logger.info("app.py loaded")
logger.info(f"DASH_ASYNC_SUPPORT: {os.environ.get('DASH_ASYNC_SUPPORT', 'Not set!')}")

server = Flask(__name__)

import v2  # noqa: E402
import v3  # noqa: E402
from v2 import api_client  # noqa: E402

client = api_client.Client.from_settings(settings)
v2_app = v2.create_app(server, client=client)
v3_app = v3.create_app(server, client=client)     # after v2 (see v3/__init__.py, "Routing")


if __name__ == "__main__":
    v2_app.run(debug=DEBUG)
