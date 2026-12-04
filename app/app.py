"""Entry point of webapp_nuki (``gunicorn app:server``): the Flask server and the Dash page
(app/v2/) mounted on it at /app/nuki/."""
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
v2_app = v2.create_app(server)


if __name__ == "__main__":
    v2_app.run(debug=DEBUG)
