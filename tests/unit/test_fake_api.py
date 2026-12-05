"""Unit tests of the stub monitoring_db API itself (tests/fake_api.py) and its fixtures
(tests/fixtures/make_fixtures.py): v1/v2 metadata, v2 raw measurements, installations and
aliases, errors, gzip. Each
test's docstring is its name in the test output ("unit: fake_api: <docstring>")."""
import gzip
import importlib.util
import json
import threading
import unittest
import urllib.error
import urllib.request
from urllib.parse import urlencode

from support import FIXTURES, fake_api

RAW = "/mdb/api/v2/measurements/raw"
TB6 = "feedbeefcafe0002"          # NUKI-SIS-M6 Tekbox (device 10), data 2026-09-01..05
TB13 = "feedbeefcafe0008"         # NUKI-SIS-M13 Tekbox (device 40), no measurements


class StubTestCase(unittest.TestCase):
    def setUp(self):
        self.server = fake_api.make_server(FIXTURES, 0, "127.0.0.1")
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        self.root = f"http://127.0.0.1:{self.server.server_port}"

    def call(self, path, headers=None, **params):
        """(status, response headers, body as JSON); a gzip body is decompressed."""
        url = self.root + path + ("?" + urlencode(params) if params else "")
        req = urllib.request.Request(url, headers=headers or {})
        try:
            with urllib.request.urlopen(req, timeout=10) as r:
                status, hdrs, raw = r.status, r.headers, r.read()
        except urllib.error.HTTPError as e:
            status, hdrs, raw = e.code, e.headers, e.read()
        if hdrs.get("Content-Encoding") == "gzip":
            raw = gzip.decompress(raw)
        return status, hdrs, json.loads(raw)

    def ok(self, path, **params):
        status, _h, body = self.call(path, **params)
        self.assertEqual(status, 200, body)
        return body

    def error(self, path, status, code, **params):
        got, _h, body = self.call(path, **params)
        self.assertEqual((got, body["error"]["code"]), (status, code), body)
        self.assertEqual(set(body["error"]), {"code", "message", "details"})
        return body["error"]

    def raw(self, **params):
        return self.ok(RAW, **params)

    @staticmethod
    def column(body, key):
        keys = [c["key"] for c in body["columns"]]
        return body["values"][keys.index(key)]


class MetadataTest(StubTestCase):
    def test_v1_fields(self):
        """v1 metadata has the real API's lists and fields, no time ranges and no fixture-only fields"""
        body = self.ok("/mdb/api/v1/metadata")
        self.assertEqual(set(body), {"stations", "recording_devices", "sensors", "timeseries", "sensor_types"})
        self.assertEqual(set(body["stations"][0]),
                         {"id", "identifier", "name", "previous_identifiers", "projects", "installations"})
        self.assertEqual(set(body["stations"][0]["installations"][0]),
                         {"identifier", "kind", "name", "commissioned_at", "decommissioned_at",
                          "previous_identifiers", "details"})
        self.assertEqual(set(body["recording_devices"][0]),
                         {"id", "deveui", "display_name", "serial", "station_id", "station_identifier"})
        self.assertEqual(set(body["sensors"][0]),
                         {"id", "recording_device_deveui", "name", "type", "relative_z", "installation", "role",
                          "recording_device_id", "recording_device_serial", "station_identifier"})
        self.assertEqual(set(body["timeseries"][0]), {"id", "sensor_id", "name"})
        self.assertIn("TBSCS1", body["sensor_types"])

    def test_v2_times(self):
        """v2 metadata adds first/last_measurement_time to devices and timeseries, null without data"""
        body = self.ok("/mdb/api/v2/metadata")
        devices = {d["id"]: d for d in body["recording_devices"]}
        self.assertEqual((devices[10]["first_measurement_time"], devices[10]["last_measurement_time"]),
                         ("2026-09-01T00:00:00Z", "2026-09-05T00:00:00Z"))
        self.assertEqual((devices[11]["first_measurement_time"], devices[11]["last_measurement_time"]),
                         ("2026-10-01T00:00:00Z", "2026-10-05T00:00:00Z"))
        self.assertEqual((devices[40]["first_measurement_time"], devices[40]["last_measurement_time"]), (None, None))
        series = {t["id"]: t for t in body["timeseries"]}
        self.assertEqual(series[11032]["name"], "XAngle")
        self.assertEqual(series[11032]["last_measurement_time"], "2026-10-05T00:00:00Z")
        self.assertIsNone(series[40011]["first_measurement_time"])
        self.assertNotIn("_datatype", series[11032])

    def test_v2_narrowing(self):
        """v2 metadata station/serial narrow the lists (station by identifier or by a unique name)"""
        body = self.ok("/mdb/api/v2/metadata", station="NUKI-SIS-M6")
        self.assertEqual([s["identifier"] for s in body["stations"]], ["NUKI-SIS-M6"])
        self.assertEqual(sorted(d["id"] for d in body["recording_devices"]), [10, 11])
        self.assertEqual({s["recording_device_id"] for s in body["sensors"]}, {10, 11})
        sensor_ids = {s["id"] for s in body["sensors"]}
        self.assertTrue(all(t["sensor_id"] in sensor_ids for t in body["timeseries"]))
        body = self.ok("/mdb/api/v2/metadata", station="GIOS-SIS", serial="12096")
        self.assertEqual([d["id"] for d in body["recording_devices"]], [60])
        body = self.ok("/mdb/api/v1/metadata", station="NUKI-SIS-M6")
        self.assertEqual(sorted(d["id"] for d in body["recording_devices"]), [10, 11])

    def test_metadata_errors(self):
        """metadata: unknown parameter 400, unknown station 404, shared serial or name 400 AMBIGUOUS_SELECTOR"""
        self.assertEqual(self.error("/mdb/api/v2/metadata", 400, "INVALID_QUERY", start="x")["details"],
                         {"params": ["start"]})
        self.error("/mdb/api/v2/metadata", 404, "STATION_NOT_FOUND", station="NOPE")
        self.error("/mdb/api/v2/metadata", 400, "AMBIGUOUS_SELECTOR", serial="12096")
        # two stations with one name that is no identifier (the stub answers like the real API)
        self.server.fixtures["metadata"]["stations"] += [
            {"id": 98, "identifier": "SYN-A", "name": "Shared name"},
            {"id": 99, "identifier": "SYN-B", "name": "Shared name"}]
        err = self.error("/mdb/api/v2/metadata", 400, "AMBIGUOUS_SELECTOR", station="Shared name")
        self.assertEqual(err["details"]["stations"], ["SYN-A", "SYN-B"])


class RawTest(StubTestCase):
    def test_shape(self):
        """v2 raw: columnar shape, values aligned with time, column details, meta"""
        body = self.raw(deveui=TB6, start="2026-09-01T00:00:00Z", end="2026-09-01T06:00:00Z")
        self.assertEqual(set(body), {"request", "time", "columns", "values", "meta"})
        self.assertEqual(body["time"], ["2026-09-01T00:00:00Z", "2026-09-01T03:00:00Z", "2026-09-01T06:00:00Z"])
        self.assertEqual(len(body["columns"]), 11)
        self.assertEqual(len(body["values"]), 11)
        self.assertTrue(all(len(v) == 3 for v in body["values"]))
        self.assertEqual(body["meta"], {
            "row_count": 3, "column_count": 11, "format": "columnar", "resolution": "raw",
            "sorted": "timestamp_asc", "timezone": "UTC", "column_key_source": "canonical_db_fields",
            "column_key_pattern": "<sensor.name>__<timeseries.name>", "calibrated": True})
        detail = next(c for c in body["columns"] if c["key"] == "Weather Sensor__BarometricPressure")
        self.assertEqual(detail, {
            "key": "Weather Sensor__BarometricPressure", "recording_device_id": 10, "recording_device_serial": "",
            "sensor_id": 1002, "sensor_name": "Weather Sensor", "sensor_type": "TBSHTP06", "relative_z": 2.0,
            "installation": "NUKI-SIS-M6-MAST", "role": "measurement", "timeseries_id": 10022, "timeseries_name": "BarometricPressure", "datatype": "Pressure", "unit": "Pa",
            "calibration": None})
        self.assertEqual(self.column(body, "Weather Sensor__BarometricPressure"), [101300.0, 101310.0, 101320.0])
        self.assertEqual(self.column(body, "GroundTemp02__GroundTemperature"), [-0.2, -0.202, -0.204])
        self.assertEqual(body["request"]["start"], "2026-09-01T00:00:00Z")
        self.assertEqual(body["request"]["deveui"], TB6)

    def test_inclination_tekbox(self):
        """v2 raw: the Tekbox inclination sensor has Roll/Pitch (Angle), CompassHeading (Heading), SensorTemp"""
        body = self.raw(deveui=TB6, start="2026-09-01T00:00:00Z", end="2026-09-01T00:00:00Z",
                        sensor_name="Inclination Sensor")
        self.assertEqual({c["timeseries_name"]: c["datatype"] for c in body["columns"]},
                         {"CompassHeading": "Heading", "PitchAngle": "Angle", "RollAngle": "Angle",
                          "SensorTemp": "Temperature"})
        self.assertEqual({c["sensor_type"] for c in body["columns"]}, {"TBSCS1"})

    def test_inclusive(self):
        """v2 raw: start and end are inclusive; a range between two timestamps is empty"""
        body = self.raw(deveui=TB6, start="2026-09-01T03:00:00Z", end="2026-09-01T03:00:00Z")
        self.assertEqual(body["time"], ["2026-09-01T03:00:00Z"])
        body = self.raw(deveui=TB6, start="2026-09-01T03:00:01Z", end="2026-09-01T05:59:59+00:00")
        self.assertEqual((body["time"], body["columns"], body["values"], body["meta"]["row_count"]), ([], [], [], 0))

    def test_offset(self):
        """v2 raw: start/end with an offset are taken in UTC and echoed in UTC with Z"""
        body = self.raw(deveui=TB6, start="2026-09-01T05:00:00+02:00", end="2026-09-01T03:00:00-03:00")
        self.assertEqual(body["time"], ["2026-09-01T03:00:00Z", "2026-09-01T06:00:00Z"])
        self.assertEqual((body["request"]["start"], body["request"]["end"]),
                         ("2026-09-01T03:00:00Z", "2026-09-01T06:00:00Z"))

    def test_serial_station(self):
        """v2 raw: serial + station selects that station's device with a shared serial (keys get the serial prefix)"""
        body = self.raw(serial="12096", station="NUKI-SIS-M6", start="2026-10-01T00:00:00Z", end="2026-10-01T00:00:00Z")
        self.assertEqual({c["recording_device_id"] for c in body["columns"]}, {11})
        # As the real API: with station given (also together with serial) the keys are prefixed
        self.assertEqual(self.column(body, "12096__BatteryVoltage__BatteryVoltage"), [13.0])
        self.assertEqual(body["meta"]["column_key_pattern"], "<device>__<sensor.name>__<timeseries.name>")
        body = self.raw(serial="12096", station="GIOS-SIS", start="2026-10-01T00:00:00Z", end="2026-10-01T00:00:00Z")
        self.assertEqual({c["recording_device_id"] for c in body["columns"]}, {60})
        body = self.raw(serial="12216", start="2026-10-01T00:00:00Z", end="2026-10-01T00:00:00Z")
        self.assertEqual({c["recording_device_id"] for c in body["columns"]}, {41})
        self.assertIn("BatteryVoltage__BatteryVoltage", [c["key"] for c in body["columns"]])

    def test_campbell_columns(self):
        """v2 raw: Campbell inclinometer X/YAngle every 6 h, null at the 3-hourly times of the other series"""
        body = self.raw(serial="12096", station="NUKI-SIS-M6", start="2026-10-01T00:00:00Z", end="2026-10-01T06:00:00Z")
        self.assertEqual(len(body["time"]), 3)
        self.assertEqual(self.column(body, "12096__Dual Axis Inclinometer__XAngle"), [0.45, None, 0.452])
        self.assertEqual(self.column(body, "12096__Dual Axis Inclinometer__YAngle"), [-0.3, None, -0.302])
        self.assertEqual(self.column(body, "12096__Weather Sensor__AirTemp"), [3.0, 2.95, 2.9])
        detail = next(c for c in body["columns"] if c["timeseries_name"] == "XAngle")
        self.assertEqual((detail["datatype"], detail["unit"], detail["sensor_type"]),
                         ("Angle", "deg", "Level Developments SOLAR-2-45-2-RS485M"))

    def test_no_data_columns(self):
        """v2 raw: a sensor without data in the range has no column; a device without data gives empty lists"""
        body = self.raw(serial="12096", station="NUKI-SIS-M6", start="2026-10-01T03:00:00Z", end="2026-10-01T03:00:00Z")
        self.assertEqual(len(body["time"]), 1)
        self.assertNotIn("Dual Axis Inclinometer", {c["sensor_name"] for c in body["columns"]})
        self.assertEqual(len(body["columns"]), 7)
        body = self.raw(deveui=TB13, start="2025-01-01T00:00:00Z", end="2026-11-01T00:00:00Z")
        self.assertEqual((body["time"], body["columns"], body["values"]), ([], [], []))

    def test_station_mode(self):
        """v2 raw: station alone gives every device, keys prefixed with the serial or device<id>"""
        body = self.raw(station="NUKI-SIS-M6", start="2026-09-05T00:00:00Z", end="2026-10-01T00:00:00Z",
                        sensor_name="BatteryVoltage")
        self.assertEqual(body["time"], ["2026-09-05T00:00:00Z", "2026-10-01T00:00:00Z"])
        self.assertEqual([c["key"] for c in body["columns"]],
                         ["device10__BatteryVoltage__BatteryVoltage", "12096__BatteryVoltage__BatteryVoltage"])
        self.assertEqual(body["values"], [[3.668, None], [None, 13.0]])
        self.assertEqual(body["meta"]["column_key_pattern"], "<device>__<sensor.name>__<timeseries.name>")
        self.assertEqual(body["request"]["station"], "NUKI-SIS-M6")

    def test_filters(self):
        """v2 raw: sensor_name__in and timeseries_name filter the columns"""
        body = self.raw(deveui=TB6, start="2026-09-01T00:00:00Z", end="2026-09-01T00:00:00Z",
                        sensor_name__in="GroundTemp01,GroundTemp03")
        self.assertEqual([c["sensor_name"] for c in body["columns"]], ["GroundTemp01", "GroundTemp03"])
        body = self.raw(deveui=TB6, start="2026-09-01T00:00:00Z", end="2026-09-01T00:00:00Z",
                        timeseries_name="GroundTemperature")
        self.assertEqual([c["relative_z"] for c in body["columns"]], [-0.1, -0.25, -0.5])
        body = self.raw(deveui=TB6, start="2026-09-01T00:00:00Z", end="2026-09-01T00:00:00Z", relative_z_max="0")
        self.assertEqual(len(body["columns"]), 3)

    def test_calibrated_masked(self):
        """v2 raw: calibrated=false is echoed in meta; include_masked=true adds all-false masked arrays"""
        body = self.raw(serial="12096", station="NUKI-SIS-M6", start="2026-10-01T00:00:00Z", end="2026-10-01T03:00:00Z",
                        calibrated="false", include_masked="true",
                        sensor_name__in="BatteryVoltage,Dual Axis Inclinometer")
        self.assertFalse(body["meta"]["calibrated"])
        self.assertEqual(body["masked"], [[False, False]] + [[False, None]] * 3)

    def test_errors(self):
        """v2 raw: 400 INVALID_QUERY / AMBIGUOUS_SELECTOR and 404 *_NOT_FOUND as the real API"""
        day = {"start": "2026-10-01T00:00:00Z", "end": "2026-10-01T00:00:00Z"}
        self.error(RAW, 400, "INVALID_QUERY", deveui=TB6, start="2026-10-02T00:00:00Z", end="2026-10-01T00:00:00Z")
        self.error(RAW, 400, "INVALID_QUERY", deveui=TB6, start="2026-10-01T00:00:00", end="2026-10-01T00:00:00Z")
        self.error(RAW, 400, "INVALID_QUERY", deveui=TB6, start="2026-10-01", end="2026-10-01T00:00:00Z")
        self.error(RAW, 400, "INVALID_QUERY", deveui=TB6, start="2026-10-01T00:00:00Z")
        self.error(RAW, 400, "INVALID_QUERY", **day)
        self.error(RAW, 400, "INVALID_QUERY", deveui=TB6, station="NUKI-SIS-M6", **day)
        self.error(RAW, 400, "INVALID_QUERY", deveui=TB6, calibrated="yes", **day)
        self.error(RAW, 400, "INVALID_QUERY", deveui=TB6, resolution="daily", **day)
        err = self.error(RAW, 400, "AMBIGUOUS_SELECTOR", serial="12096", **day)
        self.assertEqual(err["details"], {"serial": "12096", "stations": ["GIOS-SIS", "NUKI-SIS-M6"]})
        self.error(RAW, 404, "DEVEUI_NOT_FOUND", deveui="0000000000000000", **day)
        self.error(RAW, 404, "SERIAL_NOT_FOUND", serial="99999", **day)
        self.error(RAW, 404, "SERIAL_NOT_FOUND", serial="12216", station="NUKI-SIS-M6", **day)
        self.error(RAW, 404, "STATION_NOT_FOUND", station="NOPE", **day)


DAILY = "/mdb/api/v2/measurements/daily"


class DailyTest(StubTestCase):
    def daily(self, **params):
        return self.ok(DAILY, **params)

    def test_shape(self):
        """v2 daily: UTC days, the columns of raw, mean/min/max/count per column aligned with time, meta"""
        params = {"deveui": TB6, "start": "2026-09-01T00:00:00Z", "end": "2026-09-05T00:00:00Z"}
        body = self.daily(**params)
        raw = self.raw(**params)
        self.assertEqual(set(body), {"request", "time", "columns", "values", "meta"})
        self.assertEqual(body["time"], ["2026-09-01", "2026-09-02", "2026-09-03", "2026-09-04", "2026-09-05"])
        self.assertEqual(body["columns"], raw["columns"])
        self.assertEqual(set(body["values"]), {"mean", "min", "max", "count"})
        for k in ("mean", "min", "max", "count"):
            self.assertEqual(len(body["values"][k]), 11)
            self.assertTrue(all(len(v) == 5 for v in body["values"][k]))
        self.assertEqual((body["meta"]["resolution"], body["meta"]["row_count"], body["meta"]["column_count"]),
                         ("daily", 5, 11))
        i = [c["key"] for c in body["columns"]].index("BatteryVoltage__BatteryVoltage")
        self.assertEqual([body["values"][k][i][0] for k in ("min", "max", "count")], [3.693, 3.7, 8])
        self.assertAlmostEqual(body["values"]["mean"][i][0], 3.6965)
        self.assertEqual(body["values"]["count"][i], [8, 8, 8, 8, 1])

    def test_inclusive_partial_day(self):
        """v2 daily: start and end filter the raw timestamps, so a partial day counts only its part"""
        body = self.daily(deveui=TB6, start="2026-09-01T12:00:00Z", end="2026-09-02T03:00:00Z")
        i = [c["key"] for c in body["columns"]].index("BatteryVoltage__BatteryVoltage")
        self.assertEqual((body["time"], body["values"]["count"][i]), (["2026-09-01", "2026-09-02"], [4, 2]))

    def test_missing_days(self):
        """v2 daily: a column without measurements on a day has null mean/min/max and count 0"""
        body = self.daily(station="NUKI-SIS-M6", start="2026-09-05T00:00:00Z", end="2026-10-01T00:00:00Z")
        self.assertEqual(body["time"], ["2026-09-05", "2026-10-01"])
        keys = [c["key"] for c in body["columns"]]
        tb = keys.index("device10__BatteryVoltage__BatteryVoltage")
        cs = keys.index("12096__BatteryVoltage__BatteryVoltage")
        self.assertEqual((body["values"]["count"][tb], body["values"]["mean"][tb][1]), ([1, 0], None))
        self.assertEqual(body["values"]["count"][cs], [0, 1])

    def test_errors_and_masked(self):
        """v2 daily: the errors of raw; include_masked adds no masked array; gzip when accepted"""
        day = {"start": "2026-10-01T00:00:00Z", "end": "2026-10-01T00:00:00Z"}
        self.error(DAILY, 400, "INVALID_QUERY", deveui=TB6, start="2026-10-02T00:00:00Z", end="2026-10-01T00:00:00Z")
        self.error(DAILY, 400, "AMBIGUOUS_SELECTOR", serial="12096", **day)
        self.error(DAILY, 404, "DEVEUI_NOT_FOUND", deveui="0000000000000000", **day)
        self.error(DAILY, 404, "STATION_NOT_FOUND", station="NOPE", **day)
        self.assertNotIn("masked", self.daily(deveui=TB6, include_masked="true", start="2026-09-01T00:00:00Z",
                                              end="2026-09-02T00:00:00Z"))
        status, hdrs, _b = self.call(DAILY, headers={"Accept-Encoding": "gzip"}, deveui=TB6, **day)
        self.assertEqual((status, hdrs.get("Content-Encoding")), (200, "gzip"))


M9_OLD = {"start": "2024-10-14T00:00:00Z", "end": "2024-10-14T03:00:00Z"}     # device 20 (Tekbox), SIS2024-03
M9_NEW = {"start": "2026-09-19T00:00:00Z", "end": "2026-09-19T03:00:00Z"}     # device 30 (CR300), SIS2026-02
M9_ALL = {"start": "2024-10-14T00:00:00Z", "end": "2026-09-19T00:00:00Z"}
TB9 = "feedbeefcafe0001"           # NUKI-SIS-M9 Tekbox (device 20), serial null
META2 = "/mdb/api/v2/metadata"


class InstallationFixtureTest(StubTestCase):
    def test_station_installations(self):
        """metadata: every station has a borehole, each NUKI station a mast <station>-MAST; M9 two boreholes, listed by identifier"""
        body = self.ok("/mdb/api/v1/metadata")
        for st in body["stations"]:
            kinds = [i["kind"] for i in st["installations"]]
            self.assertIn("borehole", kinds, st["identifier"])
            idents = [i["identifier"] for i in st["installations"]]
            self.assertEqual(idents, sorted(idents))
            if st["identifier"].startswith("NUKI-SIS-M"):
                self.assertIn(st["identifier"] + "-MAST", idents)
                self.assertEqual(st["projects"], ["NUKI"])
        m9 = next(s for s in body["stations"] if s["identifier"] == "NUKI-SIS-M9")
        self.assertEqual([(i["identifier"], i["kind"]) for i in m9["installations"]],
                         [("NUKI-SIS-M9-MAST", "mast"), ("SIS2024-03", "borehole"), ("SIS2026-02", "borehole")])
        old, new = m9["installations"][1], m9["installations"][2]
        self.assertEqual(old["decommissioned_at"], "2026-09-01T00:00:00Z")
        self.assertIsNone(new["decommissioned_at"])
        self.assertEqual(new["previous_identifiers"], ["NUKI2026-M9"])
        self.assertEqual(m9["previous_identifiers"], ["SIS2024-03", "NUKI2026-M9"])

    def test_sensor_roles(self):
        """metadata: ground temperatures at the borehole, weather/inclination at the mast, battery health without installation"""
        body = self.ok("/mdb/api/v1/metadata")
        installations = {s["identifier"]: {i["identifier"]: i["kind"] for i in s["installations"]}
                         for s in body["stations"]}
        for sensor in body["sensors"]:
            own = installations[sensor["station_identifier"]]
            if sensor["name"] == "BatteryVoltage":
                self.assertEqual((sensor["installation"], sensor["role"]), (None, "health"))
            elif sensor["name"].startswith("GroundTemp"):
                self.assertEqual((own[sensor["installation"]], sensor["role"]), ("borehole", "measurement"))
            else:
                self.assertEqual((own[sensor["installation"]], sensor["role"]), ("mast", "measurement"))
        by_device = {}
        for sensor in body["sensors"]:
            if sensor["name"].startswith("GroundTemp"):
                by_device.setdefault(sensor["recording_device_id"], set()).add(sensor["installation"])
        self.assertEqual((by_device[20], by_device[30]), ({"SIS2024-03"}, {"SIS2026-02"}))


class InstallationMetadataTest(StubTestCase):
    def test_borehole(self):
        """metadata installation=: the station with only that installation, its sensors, series and devices (v1 and v2)"""
        for path in ("/mdb/api/v1/metadata", META2):
            body = self.ok(path, installation="SIS2024-03")
            self.assertEqual([s["identifier"] for s in body["stations"]], ["NUKI-SIS-M9"])
            self.assertEqual([i["identifier"] for i in body["stations"][0]["installations"]], ["SIS2024-03"])
            self.assertEqual([d["id"] for d in body["recording_devices"]], [20])
            self.assertEqual(sorted(s["name"] for s in body["sensors"]), ["GroundTemp01", "GroundTemp02", "GroundTemp03"])
            self.assertEqual({s["installation"] for s in body["sensors"]}, {"SIS2024-03"})
            self.assertEqual(sorted(t["sensor_id"] for t in body["timeseries"]), [2004, 2005, 2006])
            self.assertEqual(body["sensor_types"], ["Thermistor"])
            self.assertNotIn("installation_alias", body)

    def test_mast_and_serial(self):
        """metadata installation= with serial narrows to that device; a device without sensors there is left out"""
        body = self.ok(META2, installation="NUKI-SIS-M9-MAST")
        self.assertEqual(sorted(d["id"] for d in body["recording_devices"]), [20, 30])
        self.assertEqual({s["name"] for s in body["sensors"]}, {"Weather Sensor", "Inclination Sensor",
                                                                "Dual Axis Inclinometer"})
        body = self.ok(META2, installation="NUKI-SIS-M9-MAST", serial="12215")
        self.assertEqual([d["id"] for d in body["recording_devices"]], [30])
        self.assertEqual(body["recording_devices"][0]["first_measurement_time"], "2026-09-19T00:00:00Z")
        body = self.ok(META2, installation="SIS2024-03", serial="12215")
        self.assertEqual((body["recording_devices"], body["sensors"], body["timeseries"]), ([], [], []))
        self.assertEqual([s["identifier"] for s in body["stations"]], ["NUKI-SIS-M9"])

    def test_station_check(self):
        """metadata installation= with station: the installation's station (identifier, name or alias) or 400 SELECTOR_MISMATCH"""
        body = self.ok(META2, installation="SIS2026-02", station="NUKI-SIS-M9")
        self.assertEqual([d["id"] for d in body["recording_devices"]], [30])
        body = self.ok(META2, installation="SIS2026-02", station="SIS2024-03")   # old identifier of M9
        self.assertEqual(body["station_alias"], {"requested": "SIS2024-03", "station": "NUKI-SIS-M9"})
        err = self.error(META2, 400, "SELECTOR_MISMATCH", installation="SIS2026-02", station="NUKI-SIS-M6")
        self.assertEqual(err["details"], {"installation": "SIS2026-02", "station": "NUKI-SIS-M6",
                                          "installation_station": "NUKI-SIS-M9"})

    def test_unknown_and_alias(self):
        """metadata: unknown installation 404 STATION_NOT_FOUND (details.installation); a previous identifier is an alias"""
        err = self.error(META2, 404, "STATION_NOT_FOUND", installation="NOPE")
        self.assertEqual(err["details"], {"installation": "NOPE"})
        status, hdrs, body = self.call(META2, installation="NUKI2026-M9")
        self.assertEqual(status, 200)
        self.assertEqual(hdrs.get("Deprecation"), "true")
        self.assertEqual(body["installation_alias"], {"requested": "NUKI2026-M9", "installation": "SIS2026-02"})
        self.assertEqual([i["identifier"] for i in body["stations"][0]["installations"]], ["SIS2026-02"])
        _s, hdrs, body = self.call(META2, installation="SIS2026-02")
        self.assertIsNone(hdrs.get("Deprecation"))
        self.assertNotIn("installation_alias", body)

    def test_station_alias(self):
        """metadata: a previous station identifier resolves to the station, with station_alias and Deprecation"""
        status, hdrs, body = self.call(META2, station="SIS2024-01")
        self.assertEqual((status, hdrs.get("Deprecation")), (200, "true"))
        self.assertEqual(body["station_alias"], {"requested": "SIS2024-01", "station": "NUKI-SIS-M6"})
        self.assertEqual([s["identifier"] for s in body["stations"]], ["NUKI-SIS-M6"])
        _s, hdrs, body = self.call(META2, station="NUKI-SIS-M6")
        self.assertIsNone(hdrs.get("Deprecation"))
        self.assertNotIn("station_alias", body)

    def test_ambiguous_aliases(self):
        """metadata: a previous identifier listed by two stations or installations is 400 AMBIGUOUS_SELECTOR"""
        stations = self.server.fixtures["metadata"]["stations"]
        stations += [{"id": 98, "identifier": "SYN-A", "name": "SYN-A", "previous_identifiers": ["OLD"],
                      "installations": [{"identifier": "SYN-A-1", "kind": "borehole", "previous_identifiers": ["OLDH"]}]},
                     {"id": 99, "identifier": "SYN-B", "name": "SYN-B", "previous_identifiers": ["OLD"],
                      "installations": [{"identifier": "SYN-B-1", "kind": "borehole", "previous_identifiers": ["OLDH"]}]}]
        err = self.error(META2, 400, "AMBIGUOUS_SELECTOR", station="OLD")
        self.assertEqual(err["details"]["stations"], ["SYN-A", "SYN-B"])
        err = self.error(META2, 400, "AMBIGUOUS_SELECTOR", installation="OLDH")
        self.assertEqual(err["details"], {"installation": "OLDH", "installations": ["SYN-A-1", "SYN-B-1"]})


class InstallationMeasurementTest(StubTestCase):
    def test_borehole_alone(self):
        """v2 raw installation= alone: station mode keys, only the sensors at that installation"""
        body = self.raw(installation="SIS2026-02", **M9_NEW)
        self.assertEqual([c["key"] for c in body["columns"]],
                         [f"12215__GroundTemp0{i}__GroundTemperature" for i in (1, 2, 3)])
        self.assertEqual({(c["installation"], c["role"]) for c in body["columns"]}, {("SIS2026-02", "measurement")})
        self.assertEqual(self.column(body, "12215__GroundTemp01__GroundTemperature"), [-3.1, -3.102])
        self.assertEqual(body["request"]["installation"], "SIS2026-02")
        self.assertIsNone(body["request"]["station"])
        self.assertEqual(body["meta"]["column_key_pattern"], "<device>__<sensor.name>__<timeseries.name>")
        # the decommissioned borehole: the Tekbox's data (no serial: device<id> prefix), none of the CR300's
        body = self.raw(installation="SIS2024-03", **M9_ALL)
        self.assertEqual({c["key"].split("__")[0] for c in body["columns"]}, {"device20"})
        self.assertEqual(len(body["columns"]), 3)

    def test_mast_across_loggers(self):
        """v2 raw installation= of the mast: weather and inclination series of both loggers, no battery or ground"""
        body = self.raw(installation="NUKI-SIS-M9-MAST", **M9_ALL)
        self.assertEqual({c["recording_device_id"] for c in body["columns"]}, {20, 30})
        self.assertEqual({c["sensor_name"] for c in body["columns"]},
                         {"Weather Sensor", "Inclination Sensor", "Dual Axis Inclinometer"})
        self.assertIn("12215__Weather Sensor__AirTemp", [c["key"] for c in body["columns"]])
        self.assertIn("device20__Weather Sensor__AirTemp", [c["key"] for c in body["columns"]])

    def test_narrow_to_device(self):
        """v2 raw installation= with serial (station mode keys) or deveui (plain keys) narrows to that device"""
        body = self.raw(installation="NUKI-SIS-M9-MAST", serial="12215", **M9_ALL)
        self.assertEqual({c["recording_device_id"] for c in body["columns"]}, {30})
        self.assertTrue(all(c["key"].startswith("12215__") for c in body["columns"]))
        body = self.raw(installation="NUKI-SIS-M9-MAST", deveui=TB9, **M9_ALL)
        self.assertEqual({c["recording_device_id"] for c in body["columns"]}, {20})
        self.assertIn("Weather Sensor__AirTemp", [c["key"] for c in body["columns"]])
        self.assertEqual(body["meta"]["column_key_pattern"], "<sensor.name>__<timeseries.name>")
        body = self.raw(installation="SIS2026-02", deveui=TB9, **M9_ALL)    # the Tekbox was never there
        self.assertEqual((body["time"], body["columns"]), ([], []))

    def test_station_check(self):
        """v2 raw installation= with station: the installation's station, else 400 SELECTOR_MISMATCH; unknown 404"""
        body = self.raw(installation="SIS2026-02", station="NUKI-SIS-M9", **M9_NEW)
        self.assertEqual(len(body["columns"]), 3)
        err = self.error(RAW, 400, "SELECTOR_MISMATCH", installation="SIS2026-02", station="NUKI-SIS-M6", **M9_NEW)
        self.assertEqual(err["details"]["installation_station"], "NUKI-SIS-M9")
        err = self.error(RAW, 404, "STATION_NOT_FOUND", installation="NOPE", **M9_NEW)
        self.assertEqual(err["details"], {"installation": "NOPE"})
        self.error(RAW, 404, "SERIAL_NOT_FOUND", installation="SIS2026-02", serial="12096", **M9_NEW)
        self.error(RAW, 400, "INVALID_QUERY", installation="SIS2026-02", deveui=TB9, station="NUKI-SIS-M9", **M9_NEW)

    def test_filters(self):
        """v2 raw installation= with sensor_name, sensor_name__in and timeseries_name"""
        body = self.raw(installation="SIS2026-02", sensor_name__in="GroundTemp01,GroundTemp03", **M9_NEW)
        self.assertEqual([c["sensor_name"] for c in body["columns"]], ["GroundTemp01", "GroundTemp03"])
        body = self.raw(installation="SIS2026-02", sensor_name="GroundTemp02", **M9_NEW)
        self.assertEqual([c["sensor_name"] for c in body["columns"]], ["GroundTemp02"])
        body = self.raw(installation="NUKI-SIS-M9-MAST", timeseries_name="AirTemp", **M9_ALL)
        self.assertEqual([c["key"] for c in body["columns"]],
                         ["device20__Weather Sensor__AirTemp", "12215__Weather Sensor__AirTemp"])
        # a filter naming a sensor that is not at the installation gives nothing
        body = self.raw(installation="SIS2026-02", sensor_name__in="BatteryVoltage", **M9_NEW)
        self.assertEqual(body["columns"], [])
        self.assertEqual(body["request"]["filters"]["sensor_name__in"], ["BatteryVoltage"])

    def test_health_details(self):
        """v2 raw: the battery column has installation null and role health; filters work in station mode"""
        body = self.raw(station="NUKI-SIS-M9", sensor_name__in="BatteryVoltage,Weather Sensor",
                        timeseries_name="BatteryVoltage", **M9_NEW)
        self.assertEqual([(c["key"], c["installation"], c["role"]) for c in body["columns"]],
                         [("12215__BatteryVoltage__BatteryVoltage", None, "health")])
        self.assertIsNone(body["request"]["installation"])

    def test_aliases(self):
        """v2 raw/daily: a previous installation or station identifier answers with the alias field and Deprecation"""
        for path in (RAW, DAILY):
            status, hdrs, body = self.call(path, installation="NUKI2026-M9", **M9_NEW)
            self.assertEqual((status, hdrs.get("Deprecation")), (200, "true"))
            self.assertEqual(body["installation_alias"], {"requested": "NUKI2026-M9", "installation": "SIS2026-02"})
            self.assertEqual(body["request"]["installation"], "NUKI2026-M9")
            self.assertEqual(len(body["columns"]), 3)
            status, hdrs, body = self.call(path, station="NUKI2026-M9", sensor_name="BatteryVoltage", **M9_NEW)
            self.assertEqual((status, hdrs.get("Deprecation")), (200, "true"))
            self.assertEqual(body["station_alias"], {"requested": "NUKI2026-M9", "station": "NUKI-SIS-M9"})
            _s, hdrs, body = self.call(path, installation="SIS2026-02", **M9_NEW)
            self.assertIsNone(hdrs.get("Deprecation"))
            self.assertFalse({"installation_alias", "station_alias"} & set(body))

    def test_daily(self):
        """v2 daily installation=: the columns of raw, the errors of raw"""
        params = {"installation": "NUKI-SIS-M9-MAST", "serial": "12215",
                  "start": "2026-09-19T00:00:00Z", "end": "2026-09-23T00:00:00Z"}
        body = self.ok(DAILY, **params)
        self.assertEqual(body["columns"], self.raw(**params)["columns"])
        self.assertEqual(body["time"], ["2026-09-19", "2026-09-20", "2026-09-21", "2026-09-22", "2026-09-23"])
        self.assertEqual(body["request"]["installation"], "NUKI-SIS-M9-MAST")
        self.error(DAILY, 400, "SELECTOR_MISMATCH", installation="SIS2026-02", station="NUKI-SIS-M7", **M9_NEW)
        self.error(DAILY, 404, "STATION_NOT_FOUND", installation="NOPE", **M9_NEW)


class ServerTest(StubTestCase):
    def test_gzip(self):
        """v2 raw is gzip-compressed only when the request sends Accept-Encoding: gzip"""
        params = {"deveui": TB6, "start": "2026-09-01T00:00:00Z", "end": "2026-09-02T00:00:00Z"}
        status, hdrs, body = self.call(RAW, headers={"Accept-Encoding": "gzip, deflate"}, **params)
        self.assertEqual((status, hdrs.get("Content-Encoding")), (200, "gzip"))
        self.assertEqual(body["meta"]["row_count"], 9)
        status, hdrs, _body = self.call(RAW, **params)
        self.assertIsNone(hdrs.get("Content-Encoding"))
        _s, hdrs, _b = self.call("/mdb/api/v2/metadata", headers={"Accept-Encoding": "gzip"})
        self.assertIsNone(hdrs.get("Content-Encoding"))

    def test_force_and_record(self):
        """server.force answers every API path; server.requests and server.headers record each request"""
        self.server.force = fake_api.QUERY_TIMEOUT
        self.error(RAW, 504, "QUERY_TIMEOUT", deveui=TB6, start="x", end="y")
        self.error("/api/v2/metadata", 504, "QUERY_TIMEOUT")
        self.assertEqual(self.server.requests, [(RAW, {"deveui": TB6, "start": "x", "end": "y"}),
                                                ("/api/v2/metadata", {})])
        self.assertEqual(len(self.server.headers), 2)
        self.assertIn("host", self.server.headers[0])


class FixtureTest(unittest.TestCase):
    def test_up_to_date(self):
        """the fixture files equal the output of tests/fixtures/make_fixtures.py"""
        spec = importlib.util.spec_from_file_location("make_fixtures", FIXTURES / "make_fixtures.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        for name, text in module.render().items():
            on_disk = (FIXTURES / name).read_text(encoding="utf-8").replace("\r\n", "\n")
            self.assertEqual(on_disk, text, f"{name} is stale: run python tests/fixtures/make_fixtures.py")


if __name__ == "__main__":
    unittest.main()
