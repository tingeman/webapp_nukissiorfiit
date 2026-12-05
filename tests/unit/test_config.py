"""Unit tests of the settings (app/config.py): stale INFLUXDB_* keys (the production env file still
sets them) must not break startup. Each test's docstring is its name in the test output
("unit: config: <docstring>")."""
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from support import config

STALE = {"INFLUXDB_URL": "http://old:8086", "INFLUXDB_TOKEN": "t", "INFLUXDB_ORG": "o"}


class ConfigSettingsTest(unittest.TestCase):
    def setUp(self):
        self.cwd = os.getcwd()
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)
        os.chdir(self.tmp)  # ConfigSettings reads ".env" from the working directory
        self.addCleanup(os.chdir, self.cwd)
        patcher = mock.patch.dict(os.environ, {"DEBUG": "False"})
        patcher.start()
        self.addCleanup(patcher.stop)
        for key in STALE:
            os.environ.pop(key, None)

    def test_without_influxdb_keys(self):
        """settings load without any INFLUXDB_* key and have no influxdb fields"""
        settings = config.ConfigSettings()
        self.assertFalse(any(name.startswith("influxdb") for name in settings.model_dump()))

    def test_stale_influxdb_environment_variables(self):
        """settings load with stale INFLUXDB_URL/TOKEN/ORG environment variables"""
        with mock.patch.dict(os.environ, STALE):
            settings = config.ConfigSettings()
        self.assertFalse(settings.DEBUG)

    def test_stale_influxdb_keys_in_dotenv_file(self):
        """settings load with stale INFLUXDB_URL/TOKEN/ORG lines in a .env file"""
        lines = ["DEBUG=False", *(f"{k}={v}" for k, v in STALE.items())]
        (self.tmp / ".env").write_text("\n".join(lines) + "\n")
        settings = config.ConfigSettings()
        self.assertFalse(settings.DEBUG)
        self.assertFalse(hasattr(settings, "influxdb_url"))
