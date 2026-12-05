"""Unit tests of the v3 data access in app/v2/api_client.py (docs/plan/PLAN_v3-layout.md T2),
against the stub monitoring_db API (tests/fake_api.py): the station model (installations,
devices and their device sensors, the "Compare with..." series), the installation-scoped
daily/raw fetches (chunks, parallel cap, logger narrowing, splitting by logger for join.py) and
the filtered fetches (sensor_name__in, timeseries_name). The fixture data is described in
tests/fixtures/make_fixtures.py. Each test's docstring is its name in the test output
("unit: v3_api_client: <docstring>")."""
import copy
import datetime as dt
import json
import unittest

import numpy as np

from support import ApiTestCase, ManualThreads, config, fake_api
from v2 import api_client, join, texts
from v2.api_client import ApiError, Client

UTC = dt.timezone.utc
NOW = dt.datetime(2026, 11, 15, 12, 0, tzinfo=UTC)
M9 = "NUKI-SIS-M9"
MAST_M9 = "NUKI-SIS-M9-MAST"
TEKBOX_M9 = "deveui:feedbeefcafe0001"          # device 20, 2024-10-14..18, borehole SIS2024-03
CAMPBELL_M9 = "serial:NUKI-SIS-M9:12215"       # device 30, 2026-09-19..23, borehole SIS2026-02
TEKBOX_M6 = "deveui:feedbeefcafe0002"
CAMPBELL_M6 = "serial:NUKI-SIS-M6:12096"
M9_START, M9_END = "2024-10-01", "2026-10-01"


class V3ClientCase(ApiTestCase):
    def setUp(self):
        super().setUp()
        self.set_settings(backend_api_daily_chunk_years=3)
        self.client = Client.from_settings(config.settings, start_thread=ManualThreads())

    def model(self, station=M9):
        return self.client.station_model(station)

    def measurement_requests(self):
        return [(path.rsplit("/", 1)[-1], params) for path, params in self.server.requests
                if "/measurements/" in path]


# ---- station model ------------------------------------------------------------------------------

class StationModelTest(V3ClientCase):
    def test_m9_installations(self):
        """M9: boreholes by commissioning (SIS2024-03, SIS2026-02), then the mast; labels, prefixes, periods, loggers"""
        m = self.model()
        self.assertEqual(m["station"], M9)
        insts = m["installations"]
        self.assertEqual([(i["identifier"], i["kind"]) for i in insts],
                         [("SIS2024-03", "borehole"), ("SIS2026-02", "borehole"), (MAST_M9, "mast")])
        self.assertEqual([i["label"] for i in insts], ["SIS2024-03", "SIS2026-02", MAST_M9])
        self.assertEqual([i["prefix"] for i in insts], ["Borehole SIS2024-03", "Borehole SIS2026-02", "Mast"])
        self.assertEqual((insts[0]["commissioned_at"], insts[0]["decommissioned_at"]),
                         ("2024-08-22T00:00:00Z", "2026-09-01T00:00:00Z"))
        self.assertEqual([i["loggers"] for i in insts], [[TEKBOX_M9], [CAMPBELL_M9], [TEKBOX_M9, CAMPBELL_M9]])
        self.assertEqual([s["name"] for s in insts[0]["sensors"]], ["GroundTemp01", "GroundTemp02", "GroundTemp03"])
        self.assertEqual(insts[0]["sensors"][0]["timeseries"], ["GroundTemperature"])
        self.assertEqual({s["logger"] for s in insts[2]["sensors"]}, {TEKBOX_M9, CAMPBELL_M9})

    def test_ordering_rule(self):
        """installations: borehole(s), mast(s), other kinds; within a kind by commissioned_at (unset last), then identifier"""
        def inst(ident, kind, commissioned=None, name=None):
            return {"identifier": ident, "kind": kind, "name": name, "commissioned_at": commissioned,
                    "decommissioned_at": None, "previous_identifiers": [], "details": {}}
        meta = {"stations": [{"identifier": "S", "installations": [
            inst("A-WX", "weather"), inst("Z-MAST", "mast"), inst("B-MAST", "mast", name="North mast"),
            inst("C", "borehole"), inst("D", "borehole", "2025-01-01T00:00:00Z"),
            inst("E", "borehole", "2020-01-01T00:00:00Z")]}],
            "recording_devices": [], "sensors": [], "timeseries": []}
        m = api_client.station_model(meta, "S")
        self.assertEqual([i["identifier"] for i in m["installations"]], ["E", "D", "C", "B-MAST", "Z-MAST", "A-WX"])
        self.assertEqual([i["prefix"] for i in m["installations"]],
                         ["Borehole E", "Borehole D", "Borehole C", "North mast", "Mast Z-MAST", "Weather A-WX"])
        self.assertEqual(m["installations"][3]["label"], "North mast")

    def test_devices_and_device_sensors(self):
        """devices: loggers with data by first measurement, logger-entry values; device sensors are those without installation"""
        m = self.model()
        catalogue = self.client.mast(M9)
        self.assertEqual([d["value"] for d in m["devices"]], [TEKBOX_M9, CAMPBELL_M9])
        self.assertEqual([d["label"] for d in m["devices"]], [lg["label"] for lg in catalogue["loggers"]])
        self.assertEqual([d["display_name"] for d in m["devices"]], ["Tekbox_TBSL1_2", "CR300_M9"])
        for d in m["devices"]:
            self.assertEqual([(s["name"], s["role"], s["installation"]) for s in d["sensors"]],
                             [("BatteryVoltage", "health", None)])
        self.assertEqual(m["devices"][0]["installations"], ["SIS2024-03", MAST_M9])
        # a device without measurements (M7, device 70) is not a device of the model
        self.assertEqual([d["value"] for d in self.model("NUKI-SIS-M7")["devices"]], ["serial:NUKI-SIS-M7:12217"])

    def test_older_api(self):
        """metadata without installations and without sensor installation/role keys: no installations, every sensor is a device sensor"""
        meta = copy.deepcopy(self.client.metadata_v2(M9))
        for st in meta["stations"]:
            st.pop("installations", None)
        for s in meta["sensors"]:
            s.pop("installation", None)
            s.pop("role", None)
        m = api_client.station_model(meta, M9)
        self.assertEqual(m["installations"], [])
        self.assertEqual(len(m["devices"][1]["sensors"]), 6)
        self.assertTrue(all(it["scope"].startswith("device:") for it in m["series"]))
        self.assertIn("CR300_M9 · Air temperature (°C)", [it["label"] for it in m["series"]])

    def test_picker_items(self):
        """series items: prefixed labels, installations then devices, ground shallow to deep, loggers and fetch arguments"""
        m = self.model()
        labels = [it["label"] for it in m["series"]]
        self.assertEqual(labels[:3], ["Borehole SIS2024-03 · -0.10 m", "Borehole SIS2024-03 · -0.25 m",
                                      "Borehole SIS2024-03 · -0.50 m"])
        for label in ("Mast · Air temperature (°C)", "Mast · Inclination X (°)", "Mast · Inclination roll (°)",
                      f"Mast · {texts.ROW_PRESSURE} (kPa)", "CR300_M9 · Battery voltage (V)",
                      "Tekbox_TBSL1_2 · Battery voltage (V)"):
            self.assertIn(label, labels)
        scopes = [it["scope"].split(":")[0] for it in m["series"]]
        self.assertEqual(scopes, sorted(scopes, key=lambda s: s != "installation"))   # installations first
        self.assertEqual(len(set(it["value"] for it in m["series"])), len(m["series"]))
        air = next(it for it in m["series"] if it["label"] == "Mast · Air temperature (°C)")
        self.assertEqual(air["value"], f"installation:{MAST_M9}|Weather Sensor|AirTemp")
        self.assertEqual(air["loggers"], [TEKBOX_M9, CAMPBELL_M9])
        self.assertEqual(air["fetch"], {"station": M9, "installation": MAST_M9, "sensor_names": ["Weather Sensor"],
                                        "timeseries_name": "AirTemp", "logger": None})
        battery = next(it for it in m["series"] if it["label"] == "CR300_M9 · Battery voltage (V)")
        self.assertEqual((battery["scope"], battery["loggers"]), (f"device:{CAMPBELL_M9}", [CAMPBELL_M9]))
        self.assertEqual(battery["fetch"], {"station": M9, "installation": None, "sensor_names": ["BatteryVoltage"],
                                            "timeseries_name": "BatteryVoltage", "logger": CAMPBELL_M9})

    def test_comma_names_not_offered(self):
        """a sensor name with a comma (sensor_name__in cannot carry it): no picker item for it, the sensor stays in the model; filterable() says why"""
        meta = copy.deepcopy(self.client.metadata_v2(M9))
        for s in meta["sensors"]:
            if s.get("name") == "Weather Sensor":
                s["name"] = "Weather, Sensor"
        m = api_client.station_model(meta, M9)
        self.assertFalse(any("Weather" in it["value"] for it in m["series"]))
        self.assertIn("Mast · Inclination X (°)", [it["label"] for it in m["series"]])
        mast = next(i for i in m["installations"] if i["identifier"] == MAST_M9)
        self.assertIn("Weather, Sensor", [s["name"] for s in mast["sensors"]])
        self.assertTrue(api_client.filterable("Weather Sensor"))
        self.assertFalse(api_client.filterable("Weather, Sensor"))
        self.assertFalse(api_client.filterable(None))

    def test_json_and_cache(self):
        """the model is plain JSON data, built from the cached v2 metadata (no second request)"""
        m = self.model()
        self.assertEqual(json.loads(json.dumps(m)), m)
        self.model()
        self.assertEqual(len(self.server.requests), 1)
        self.assertEqual(self.measurement_requests(), [])

    def test_shape_error(self):
        """metadata of an unexpected shape gives ApiError (API_INVALID) and one WARNING"""
        self.client.metadata_v2(M9)["sensors"] = [{"recording_device_id": 30}]
        self.client.metadata_v2(M9)["recording_devices"] = [{"id": 30, "serial": "1", "last_measurement_time": None,
                                                             "first_measurement_time": None}, "bad"]
        with self.assertLogs("nuki.v2.api", level="WARNING") as logs:
            with self.assertRaises(ApiError) as cm:
                self.model()
        self.assertEqual((str(cm.exception), len(logs.records)), (texts.API_INVALID, 1))


# ---- installation fetches ------------------------------------------------------------------------

def ground_devices(series):
    return {s.details["recording_device_id"] for s in series.values()
            if s.details["timeseries_name"] == "GroundTemperature"}


class InstallationFetchTest(V3ClientCase):
    def test_boreholes_own_data(self):
        """M9's two boreholes give their own data: SIS2024-03 the Tekbox's, SIS2026-02 the CR300's, prefixed keys"""
        old = self.client.installation_daily("SIS2024-03", M9_START, M9_END, now=NOW)
        new = self.client.installation_daily("SIS2026-02", M9_START, M9_END, now=NOW)
        self.assertEqual(sorted(old.series), [f"device20__GroundTemp0{i}__GroundTemperature" for i in (1, 2, 3)])
        self.assertEqual(sorted(new.series), [f"12215__GroundTemp0{i}__GroundTemperature" for i in (1, 2, 3)])
        self.assertEqual((ground_devices(old.series), ground_devices(new.series)), ({20}, {30}))
        self.assertTrue(all(s.details["installation"] == "SIS2024-03" for s in old.series.values()))
        o, n = (next(iter(api_client.ground_temperature(r.series))).series for r in (old, new))
        self.assertEqual((str(o.time[0]), str(n.time[0])), ("2024-10-14", "2026-09-19"))
        self.assertNotEqual(o.mean[0], n.mean[0])
        self.assertEqual([p["installation"] for _k, p in self.measurement_requests()], ["SIS2024-03", "SIS2026-02"])

    def test_raw(self):
        """installation_raw returns RawSeries of the installation's columns only (no battery, no other installation)"""
        r = self.client.installation_raw(MAST_M9, "2026-09-19", "2026-09-20", now=NOW)
        self.assertIsInstance(r, api_client.RawResult)
        names = {(s.details["sensor_name"], s.details["installation"]) for s in r.series.values()}
        self.assertEqual({inst for _n, inst in names}, {MAST_M9})
        self.assertEqual({n for n, _i in names}, {"Weather Sensor", "Dual Axis Inclinometer"})
        air = api_client.weather(r.series, "AirTemp")[0].series
        self.assertEqual(air.time.dtype, np.dtype("datetime64[ms]"))
        self.assertEqual(len(air.time), 16)     # 3-hourly, 2026-09-19 00:00 .. 09-20 21:00

    def test_logger_narrowing(self):
        """a logger narrows the installation fetch: serial adds station+serial, deveui adds only deveui (plain keys)"""
        r = self.client.installation_daily(MAST_M9, M9_START, M9_END, CAMPBELL_M9, now=NOW)
        self.assertEqual({s.details["recording_device_id"] for s in r.series.values()}, {30})
        self.assertTrue(all(k.startswith("12215__") for k in r.series))
        r = self.client.installation_daily(MAST_M9, M9_START, M9_END, TEKBOX_M9, now=NOW)
        self.assertEqual({s.details["recording_device_id"] for s in r.series.values()}, {20})
        self.assertIn("Weather Sensor__AirTemp", r.series)
        params = [p for _k, p in self.measurement_requests()]
        self.assertEqual({k: v for k, v in params[0].items() if k not in ("start", "end")},
                         {"installation": MAST_M9, "station": M9, "serial": "12215"})
        self.assertEqual({k: v for k, v in params[1].items() if k not in ("start", "end")},
                         {"installation": MAST_M9, "deveui": "feedbeefcafe0001"})
        # a logger that never recorded the installation: no columns
        self.assertEqual(self.client.installation_daily("SIS2026-02", M9_START, M9_END, TEKBOX_M9, now=NOW).series, {})
        with self.assertRaises(ValueError):
            self.client.installation_daily(MAST_M9, M9_START, M9_END, "nonsense")

    def test_split_and_join(self):
        """split_by_logger gives per-logger dicts in catalogue order; join.join on them equals the All loggers join of the same columns"""
        m = self.model()
        r = self.client.installation_daily(MAST_M9, M9_START, M9_END, now=NOW)
        parts = api_client.split_by_logger(r.series, m)
        self.assertEqual([d["value"] for d, _s in parts], [TEKBOX_M9, CAMPBELL_M9])
        joined = join.join(parts)
        self.assertEqual(len(joined.changes), 1)
        self.assertEqual(joined.changes[0]["logger"], CAMPBELL_M9)
        # the v2 way: whole loggers, joined, restricted to the mast's columns
        loggers = {lg["value"]: lg for lg in self.client.mast(M9)["loggers"]}
        whole = [(loggers[v], self.client.daily(v, M9_START, M9_END, now=NOW).series) for v in (TEKBOX_M9, CAMPBELL_M9)]
        v2 = join.join([(lg, {k: s for k, s in ser.items() if s.details["installation"] == MAST_M9})
                        for lg, ser in whole])
        self.assertEqual(sorted(joined.series), sorted(v2.series))
        for key, s in joined.series.items():
            self.assertEqual(s.details["loggers"], v2.series[key].details["loggers"])
            self.assertEqual(s.details["breaks"], v2.series[key].details["breaks"])
            np.testing.assert_array_equal(s.mean, v2.series[key].mean)
            np.testing.assert_array_equal(s.time, v2.series[key].time)
        air = api_client.weather(joined.series, "AirTemp")
        self.assertEqual(len(air), 1)
        self.assertEqual(air[0].series.details["breaks"], [5])

    def test_split_unknown_device(self):
        """a column of a device the model does not know is kept, as its own part after the known ones"""
        m = self.model()
        r = self.client.installation_daily(MAST_M9, M9_START, M9_END, now=NOW)
        m["devices"] = m["devices"][1:]
        parts = api_client.split_by_logger(r.series, m)
        self.assertEqual([d["value"] for d, _s in parts], [CAMPBELL_M9, "device:20"])
        self.assertEqual(sum(len(s) for _d, s in parts), len(r.series))
        self.assertEqual(join.short_label(parts[1][0]), "Device 20")

    def test_request_count_and_parallel_cap(self):
        """one request per chunk (daily and raw), at most max_parallel in flight"""
        c = Client(self.root_url, daily_chunk_years=1, raw_chunk_years=1, max_parallel=2, start_thread=ManualThreads())
        self.server.delay = 0.05
        c.installation_daily(MAST_M9, M9_START, M9_END, now=NOW)
        c.installation_raw(MAST_M9, "2024-10-14", "2026-09-23", now=NOW)
        kinds = [k for k, _p in self.measurement_requests()]
        self.assertEqual(kinds.count("daily"), len(api_client.daily_chunks(M9_START, M9_END, 1, NOW)))
        self.assertEqual(kinds.count("raw"), len(api_client.raw_chunks("2024-10-14", "2026-09-23", 1, NOW)))
        self.assertEqual((kinds.count("daily"), kinds.count("raw")), (3, 2))
        self.assertEqual(self.server.max_in_flight, 2)

    def test_errors(self):
        """an unknown installation and a 504 raise ApiError with the page's texts, one WARNING each"""
        with self.assertLogs("nuki.v2.api", level="WARNING") as logs:
            with self.assertRaises(ApiError) as cm:
                self.client.installation_daily("NOPE", M9_START, M9_END, now=NOW)
        self.assertIn("STATION_NOT_FOUND", cm.exception.reason)
        self.assertTrue(str(cm.exception).startswith(texts.API_ERROR.split("{")[0]))
        self.assertEqual(len(logs.records), 1)
        self.server.force = fake_api.QUERY_TIMEOUT
        with self.assertLogs("nuki.v2.api", level="WARNING"):
            with self.assertRaises(ApiError) as cm:
                self.client.installation_raw(MAST_M9, "2026-09-19", "2026-09-20", now=NOW)
        self.assertEqual(str(cm.exception), texts.API_TIMEOUT)


# ---- filtered fetches ----------------------------------------------------------------------------

class FilteredFetchTest(V3ClientCase):
    def item(self, label):
        return next(it for it in self.model()["series"] if it["label"] == label)

    def test_picked_series(self):
        """a picked mast series: only that series, of both loggers, one request per chunk with installation and filters"""
        item = self.item("Mast · Air temperature (°C)")
        self.server.requests.clear()
        r = self.client.filtered_daily(start=M9_START, end=M9_END, now=NOW, **item["fetch"])
        self.assertEqual({(s.details["sensor_name"], s.details["timeseries_name"]) for s in r.series.values()},
                         {("Weather Sensor", "AirTemp")})
        self.assertEqual({s.details["recording_device_id"] for s in r.series.values()}, {20, 30})
        reqs = self.measurement_requests()
        self.assertEqual(len(reqs), len(api_client.daily_chunks(M9_START, M9_END, 3, NOW)))
        self.assertEqual({k: v for k, v in reqs[0][1].items() if k not in ("start", "end")},
                         {"installation": MAST_M9, "sensor_name__in": "Weather Sensor", "timeseries_name": "AirTemp"})
        joined = join.join(api_client.split_by_logger(r.series, self.model()))
        self.assertEqual(len(api_client.weather(joined.series, "AirTemp")), 1)

    def test_picked_ground_depth(self):
        """a picked borehole depth comes from that borehole only (the other borehole has the same sensor names)"""
        item = self.item("Borehole SIS2026-02 · -0.25 m")
        r = self.client.filtered_raw(start=M9_START, end=M9_END, now=NOW, **item["fetch"])
        self.assertEqual(list(r.series), ["12215__GroundTemp02__GroundTemperature"])

    def test_picked_with_logger(self):
        """the selected logger narrows a pick: with the Tekbox only its column, without a station parameter"""
        item = self.item("Mast · Air temperature (°C)")
        self.server.requests.clear()
        r = self.client.filtered_daily(start=M9_START, end=M9_END, now=NOW, **{**item["fetch"], "logger": TEKBOX_M9})
        self.assertEqual(list(r.series), ["Weather Sensor__AirTemp"])
        self.assertNotIn("station", self.measurement_requests()[0][1])

    def test_device_sensors(self):
        """the devices tab: one device's device sensors via sensor_name__in, nothing of the other device or installations"""
        m = self.model()
        device = m["devices"][1]
        names = [s["name"] for s in device["sensors"]]
        self.server.requests.clear()
        r = self.client.filtered_raw(M9, "2026-09-19", "2026-09-20", sensor_names=names, logger=device["value"], now=NOW)
        self.assertEqual(list(r.series), ["12215__BatteryVoltage__BatteryVoltage"])
        self.assertEqual(len(self.measurement_requests()), 1)
        params = self.measurement_requests()[0][1]
        self.assertEqual({k: v for k, v in params.items() if k not in ("start", "end")},
                         {"station": M9, "serial": "12215", "sensor_name__in": "BatteryVoltage"})
        self.assertEqual(len(api_client.battery(r.series)), 1)

    def test_params(self):
        """filtered_params: several sensor names joined once, deveui replaces station, no names or a comma: ValueError"""
        p = api_client.filtered_params(M9, ["A", "B", "A"], None, None, TEKBOX_M9)
        self.assertEqual(p, {"deveui": "feedbeefcafe0001", "sensor_name__in": "A,B"})
        self.assertEqual(api_client.filtered_params(M9, "A", "X"),
                         {"station": M9, "sensor_name__in": "A", "timeseries_name": "X"})
        for names in ([], [""], ["a,b"]):
            with self.subTest(names=names), self.assertRaises(ValueError):
                api_client.filtered_params(M9, names)
        with self.assertRaises(ValueError):
            self.client.filtered_daily(M9, M9_START, M9_END, sensor_names=[])
        self.assertEqual(self.measurement_requests(), [])


if __name__ == "__main__":
    unittest.main()
