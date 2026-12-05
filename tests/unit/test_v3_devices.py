"""Unit tests of the Recording devices tab of the v3 page (docs/archive/PLAN_v3-layout_COMPLETE.md, T7): the
devices card (app/v3/cards/devices.py: picker, line panels) and the "devices" fetcher of the
shared tab loading (app/v3/cards/data.py: one filtered request per chunk of the picked
device's device sensors), driven over HTTP with Flask's test client against the stub
monitoring_db API (tests/fake_api.py), as test_v3_borehole.py does. Fixture (make_fixtures.py):
Mast 9 has the Tekbox (deveui feedbeefcafe0001, 2024-10-14..18) and the Campbell CR300_M9
(serial 12215, 2026-09-19..23); the device sensor of each is BatteryVoltage (installation
null, role health). Each test's docstring is its name in the test output ("unit: v3_devices:
<docstring>")."""
import copy
import datetime as dt
import unittest

from test_v3_borehole import PERIOD, TEKBOX_DAYS, BoreholeCase, sid  # noqa: E402
from test_v3_page import ALL_M9, CAMPBELL_M9, M9, TEKBOX_M9, components, text_of  # noqa: E402

from v2 import api_client, texts as v2_texts  # noqa: E402
from v3 import tabs, texts  # noqa: E402
from v3.cards import card_id, data, devices  # noqa: E402

D = tabs.DEVICES


class DevicesCase(BoreholeCase):
    def picker(self, req, value, model):
        """The picker's server callbacks as the browser runs them, the key store as it holds
        it: value None (a new tab content): fill_device, then pick_device if that put another
        device than the request's into the picker; else pick_device. Returns (options, value,
        request) with None for an output left alone."""
        dev = card_id(devices.NAME, D, "device")
        state = [("model", "data", model), (data.key_id(D), "data", self.key_state.get(D))]
        options = None
        if value is None:
            r = self.post("fill_device", [(dev, "options"), (dev, "value")], [(data.request_id(D), "data", req)],
                          state=state)
            options, value = r[sid(dev)]["options"], r[sid(dev)]["value"]
            if value == ((req or {}).get("extra") or {}).get("device"):
                return options, value, None
        r = self.post("pick_device", [(data.request_id(D), "data")], [(dev, "value", value)],
                      state=[(data.request_id(D), "data", req)] + state)
        return options, (value if options is not None else None), r.get(sid(data.request_id(D)), {}).get("data")

    def device_requests(self, kind=None):
        return [p for p in self.measurements(kind) if "sensor_name__in" in p]


class DevicesTest(DevicesCase):
    def test_lists_devices(self):
        """Mast 9: the devices tab has the devices card, its picker lists the Tekbox and the Campbell; building the tab makes no request"""
        model = self.model()
        content = self.show(model, D)
        self.assertEqual(self.measurements(), [])
        ids = [c["props"].get("id") for c in components(content)]
        self.assertIn(card_id(devices.NAME, D, "device"), ids)
        self.assertIn(texts.TAB_DEVICES, text_of(content))
        req = self.request_of(content, D)
        self.assertEqual(req["fetch"], "devices")
        options, value, new_req = self.picker(req, None, model)
        self.assertEqual([o["value"] for o in options], [TEKBOX_M9, CAMPBELL_M9])
        self.assertIn("CR300_M9", options[1]["label"])
        self.assertEqual(value, CAMPBELL_M9)
        self.assertIsNone(new_req)          # the picker only shows the request's device
        self.assertEqual(self.measurements(), [])

    def test_default_device(self):
        """the default device: the most recent one (Campbell) with All loggers, the selected logger with a single logger; in the request's key and extra"""
        model = self.model()
        req = self.request_of(self.show(model, D), D)
        self.assertEqual(req["key"], tabs.cache_key(D, ALL_M9, *PERIOD, "daily") + [CAMPBELL_M9])
        self.assertEqual(req["extra"]["device"], CAMPBELL_M9)
        self.assertEqual(req["extra"]["sensor_names"], ["BatteryVoltage"])
        self.assertEqual(req["label"], texts.TAB_DEVICES)
        req = self.request_of(self.show(model, D, logger=TEKBOX_M9, period=TEKBOX_DAYS), D)
        self.assertEqual(req["extra"]["device"], TEKBOX_M9)
        self.assertEqual(data.default_device({"devices": []}, ALL_M9), None)

    def test_filtered_request_and_panel(self):
        """the load: one filtered /daily request per chunk with sensor_name__in of the device sensors only and the device's serial (+station); a battery voltage panel; the heading names the device"""
        model = self.model()
        _, r = self.open(model, D)
        daily = self.measurements("daily")
        self.assertEqual(len(daily), len(api_client.daily_chunks(dt.date(2024, 10, 14), dt.date(2026, 9, 23), 3)))
        self.assertEqual(self.measurements("raw"), [])
        for p in daily:
            self.assertEqual(p["sensor_name__in"], "BatteryVoltage")
            self.assertEqual((p.get("serial"), p.get("station")), ("12215", M9))
            self.assertNotIn("installation", p)
            self.assertNotIn("deveui", p)
        fig = self.part(D, devices.NAME)["figure"]
        self.assertTrue(fig["data"])
        self.assertTrue(all(t["meta"].split("|")[1] == "BatteryVoltage" for t in fig["data"] if t.get("meta")))
        titles = [a.get("text") or "" for a in fig["layout"].get("annotations") or []]
        self.assertTrue(any(v2_texts.ROW_BATTERY.split(" (")[0] in t for t in titles), titles)
        heading = text_of(r[sid(data.status_id(D, "heading"))]["children"])
        self.assertIn(texts.TAB_DEVICES, heading)
        self.assertIn("CR300_M9", heading)
        self.assertNotIn("All loggers", heading)
        self.assertIsNone(r[sid(data.status_id(D, "message"))]["children"])

    def test_deveui_device(self):
        """a deveui device (the Tekbox as single logger): the filtered request has its deveui and no station"""
        model = self.model()
        self.open(model, D, logger=TEKBOX_M9, period=TEKBOX_DAYS)
        params = self.measurements("daily")
        self.assertEqual(len(params), 1)
        self.assertEqual(params[0]["deveui"], "feedbeefcafe0001")
        self.assertEqual(params[0]["sensor_name__in"], "BatteryVoltage")
        self.assertNotIn("station", params[0])
        self.assertTrue(self.part(D, devices.NAME)["figure"]["data"])

    def test_switch_device_and_back(self):
        """picking another device triggers one load (its own filtered request); the same device and controls again make no request, also on a revisit of the tab after the pick"""
        model = self.model()
        req, _ = self.open(model, D)
        n = len(self.measurements())
        n_chunks = n
        _, _, picked = self.picker(req, TEKBOX_M9, model)
        self.assertEqual(picked["extra"]["device"], TEKBOX_M9)
        self.assertEqual(picked["key"][-1], TEKBOX_M9)
        self.assertEqual(len(self.measurements()), n)       # picking alone: no request
        self.load(picked, D)
        new = self.measurements()[n:]
        self.assertEqual(len(new), n_chunks)                 # one load: the chunks of the period
        self.assertTrue(all(p.get("deveui") == "feedbeefcafe0001" for p in new))
        n = len(self.measurements())
        # the same device and controls again: none
        r = self.load(picked, D)
        self.assertEqual(len(self.measurements()), n)
        self.assertNotIn(sid(data.store_id(D)), r)
        # a revisit of the tab: show_tab's request has the default device; the loader waits,
        # the picker puts the Tekbox back, its load is the stored one
        req2 = self.request_of(self.show(model, D), D)
        self.assertEqual(req2["extra"]["device"], CAMPBELL_M9)
        r = self.load(req2, D)          # no outputs but the key store's pending mark cleared
        self.assertEqual(list(r), [sid(data.key_id(D))])
        self.assertIsNone(self.key_state[D]["pending"])
        # the default device picked right after: the gate passes it (no stale mark)
        self.assertIsNotNone(self.gate(data.with_extra(req2, dict(req2["extra"], default=False)), D))
        self.key_state[D].pop("pending")
        _, value, back = self.picker(req2, None, model)
        self.assertEqual(value, TEKBOX_M9)
        self.assertEqual(back["key"], picked["key"])
        self.load(back, D)
        self.assertEqual(len(self.measurements()), n)
        self.assertEqual(self.stores[D]["key"], picked["key"])
        # another logger: the default device again, no memory of the pick
        req3 = self.request_of(self.show(model, D, logger=CAMPBELL_M9), D)
        self.assertIsNone(data.remembered_device(req3, self.key_state[D]))

    def test_full_mode_and_zoom(self):
        """Full: one filtered /raw request (at most a year), no /daily; the zoom refetches the window with the same filter"""
        model = self.model()
        self.open(model, D, logger=TEKBOX_M9, period=TEKBOX_DAYS, mode="full")
        kinds = [path.rsplit("/", 1)[-1] for path, _ in self.server.requests if "/measurements/" in path]
        self.assertEqual(kinds, ["raw"])
        raw = self.measurements("raw")[0]
        self.assertEqual((raw["deveui"], raw["sensor_name__in"]), ("feedbeefcafe0001", "BatteryVoltage"))
        view = self.part(D, devices.NAME)["view"]
        self.assertEqual((view["mode"], view["fetch"]), ("full", "devices"))
        cid = lambda part: card_id(devices.NAME, D, part)  # noqa: E731
        outs = [(cid("graph"), "figure"), (cid("view"), "data")]
        outs += [(data.status_id(D, p), "children") for p in ("message", "heading", "info")]
        outs += [(data.key_id(D), "data")]
        r = self.post("zoom_devices", outs, [(cid("graph"), "relayoutData",
                                            {"xaxis.range[0]": "2024-10-15 00:00:00",
                                             "xaxis.range[1]": "2024-10-16 00:00:00"})],
                      state=[(cid("view"), "data", view)])
        raws = self.measurements("raw")
        self.assertEqual(len(raws), 2)
        z = raws[-1]
        self.assertEqual((z["start"], z["end"]), ("2024-10-15T00:00:00Z", "2024-10-16T00:00:00Z"))
        self.assertEqual((z["deveui"], z["sensor_name__in"]), ("feedbeefcafe0001", "BatteryVoltage"))
        self.assertNotIn("installation", z)
        patch = r[sid(cid("graph"))]["figure"]
        xs = [op["params"]["value"] for op in patch["operations"] if op["location"][-1] == "x"]
        self.assertTrue(xs and all(x and x[0] >= "2024-10-15" for x in xs))

    def test_device_without_sensors(self):
        """a device without device sensors: a note, no request"""
        model = copy.deepcopy(self.model())
        for d in model["devices"]:
            d["sensors"] = []
        req = data.request(model, D, ALL_M9, *PERIOD, "daily", ["devices"], "devices")
        self.assertEqual(req["extra"]["sensor_names"], [])
        r = self.load(req, D)
        self.assertEqual(self.measurements(), [])
        msg = text_of(r[sid(data.status_id(D, "message"))]["children"])
        self.assertIn(texts.DEVICE_NO_SENSORS.format(device="CR300_M9 (12215)"), msg)
        self.assertEqual(self.key_state[D]["key"], req["key"])      # a revisit: still none
        self.load(req, D)
        self.assertEqual(self.measurements(), [])

    def test_comma_sensor_names(self):
        """a device sensor whose name has a comma (sensor_name__in cannot carry it): left out of the device's filter; a request carrying one anyway: a note, no request, no unexpected error"""
        model = copy.deepcopy(self.model())
        for d in model["devices"]:
            for s in d["sensors"]:
                s["name"] = "Battery, Voltage"
        req = data.request(model, D, ALL_M9, *PERIOD, "daily", ["devices"], "devices")
        self.assertEqual(req["extra"]["sensor_names"], [])
        forced = data.with_extra(req, dict(req["extra"], sensor_names=["Battery, Voltage"]))
        r = self.load(forced, D)
        self.assertEqual(self.measurements(), [])
        msg = text_of(r[sid(data.status_id(D, "message"))]["children"])
        self.assertIn(texts.DEVICE_NO_SENSORS.format(device="CR300_M9 (12215)"), msg)
        self.assertNotIn(v2_texts.UNEXPECTED, msg)

    def test_no_data(self):
        """a period without data from the device: the devices alert, the card's empty figure"""
        model = self.model()
        _, r = self.open(model, D, period=("2025-01-01", "2025-01-31"))
        msg = text_of(r[sid(data.status_id(D, "message"))]["children"])
        self.assertIn(texts.DEVICE_NO_DATA.format(device="CR300_M9 (12215)", start="2025-01-01", end="2025-01-31"),
                      msg)
        self.assertIsNone(self.part(D, devices.NAME)["view"])

    def test_registered(self):
        """the devices card is registered (tabs.MODULES, tabs.FETCHERS) with its clientside copy (store and request as inputs) and the picker callback"""
        self.assertIs(tabs.card(devices.NAME), devices)
        self.assertEqual(tabs.fetcher_of(D), "devices")
        self.assertIs(data.FETCHERS["devices"], data.fetch_devices)
        deps = self.http.get("/app/nuki/v3/_dash-dependencies").get_json()
        copies = [d for d in deps if d.get("clientside_function")
                  and any('"card":"devices"' in o for o in [d["output"]])]
        self.assertEqual(len(copies), 1)
        self.assertEqual(len(copies[0]["inputs"]), 2)

    def test_same_but_mode_with_device(self):
        """the Daily/Full switch keeps a zoom only for the same device"""
        a = tabs.cache_key(D, ALL_M9, *PERIOD, "daily") + [CAMPBELL_M9]
        self.assertTrue(data.same_but_mode(a, a[:4] + ["full", CAMPBELL_M9]))
        self.assertFalse(data.same_but_mode(a, a[:4] + ["full", TEKBOX_M9]))


if __name__ == "__main__":
    unittest.main()
