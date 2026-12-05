"""Unit tests of the v3 download card (app/v3/cards/download.py; docs/archive/PLAN_v3-layout_COMPLETE.md,
T9): the station-level card below the tabs, with v2's form and behaviour. A fresh v3 app per
test with the card registered (``tabs.MODULES["download"]``, patched for the test until
tabs.py registers it), its callbacks driven over HTTP (pattern-matching ids, scope
tabs.STATION) against the stub monitoring_db API: the layout, the ticks ("all" box) as on
v2, the years following the ticked loggers, the xlsx of NUKI-SIS-M6 All loggers, the request
pattern of v2's download (logger after logger, never two in flight), the time budget, the
running state of the button. Each test's docstring is its name in the test output
("unit: v3_download: <docstring>")."""
import base64
import json
import re
import unittest
from unittest import mock

from test_v2_download import M6_SHEETS, open_xlsx, selector
from test_v2_page import CAMPBELL_M6, TEKBOX_M6
from test_v3_page import TEKBOX_M9, CAMPBELL_M9, V3PageCase, components, ids_of, text_of

import v3  # noqa: E402
from v2 import callbacks as v2_callbacks  # noqa: E402
from v2 import texts as v2_texts  # noqa: E402
from v3 import layout, tabs, texts  # noqa: E402
from v3.cards import PageContext, card_id  # noqa: E402
from v3.cards import download  # noqa: E402

M6 = "NUKI-SIS-M6"
SCOPE = tabs.STATION


def part_id(part):
    return card_id("download", SCOPE, part)


class DownloadCardCase(V3PageCase):
    """V3PageCase with the download card registered in tabs.MODULES while the app is made."""

    def setUp(self):
        with mock.patch.dict(tabs.MODULES, {"download": download}):
            super().setUp()
            self.layout = self.http.get(v3.URL_PREFIX + "_dash-layout").get_json()
        self.catalogue = self.catalogue_store()
        self.server.requests.clear()
        self.server.max_in_flight = 0

    def catalogue_store(self):
        """The masts store after the page load and each mast chosen once (every mast with its loggers)."""
        masts = self.masts()
        for m in list(masts):
            masts = self.fill(m["name"], masts).get("masts", {}).get("data", masts)
        return masts

    def card_call(self, outputs, inputs, state=(), changed=None):
        """POST one card callback: outputs [(part, prop)]; inputs/state [(id, prop, value)],
        where id is a page id (str) or a card part (resolved to its dict id). Returns
        {(part or page id, prop): value}."""
        def resolve(i):
            return i if i in ("masts", "mast") else part_id(i)
        wanted = [(part_id(p), prop) for p, prop in outputs]
        key = None
        for k in self.dash.callback_map:
            outs = []
            for o in re.sub(r"@[0-9a-f]+$", "", k).strip(".").split("..."):
                i, prop = o.rsplit(".", 1)
                if not i.startswith("{"):
                    break
                cid = {a: (SCOPE if b == ["MATCH"] else b) for a, b in json.loads(i).items()}
                outs.append((cid, prop))
            if outs == wanted:
                key = k
                break
        self.assertIsNotNone(key, outputs)
        outs = [{"id": i, "property": p} for i, p in wanted]
        payload = {
            "output": key,
            "outputs": outs if len(outs) > 1 else outs[0],
            "inputs": [{"id": resolve(i), "property": p, "value": v} for i, p, v in inputs],
            "changedPropIds": [changed or f"{json.dumps(resolve(inputs[0][0]), separators=(',', ':'), sort_keys=True)}"
                                          f".{inputs[0][1]}"],
            "state": [{"id": resolve(i), "property": p, "value": v} for i, p, v in state],
        }
        r = self.http.post(v3.URL_PREFIX + "_dash-update-component", json=payload)
        if r.status_code == 204:
            return {}
        self.assertEqual(r.status_code, 200, r.get_data(as_text=True)[:500])
        out = {}
        for sid, props in r.get_json()["response"].items():
            cid = json.loads(sid) if sid.startswith("{") else sid
            name = cid.get("part") if isinstance(cid, dict) else cid
            for prop, value in props.items():
                out[(name, prop)] = value
        return out

    def changed(self, part, prop):
        return f"{json.dumps(part_id(part), separators=(',', ':'), sort_keys=True)}.{prop}"

    def ticks(self, all_value, values, changed, mast=M6):
        r = self.card_call([("loggers", "options"), ("loggers", "value"), ("all", "value")],
                           [("masts", "data", self.catalogue), ("all", "value", all_value),
                            ("loggers", "value", values)],
                           state=[("mast", "value", mast)], changed=changed)
        return r[("loggers", "options")], r[("loggers", "value")], r[("all", "value")]

    def years(self, values, mast):
        r = self.card_call([("from", "options"), ("from", "value"), ("to", "options"), ("to", "value")],
                           [("loggers", "value", values)],
                           state=[("mast", "value", mast), ("masts", "data", self.catalogue)])
        return [o["value"] for o in r[("from", "options")]], r[("from", "value")], r[("to", "value")]

    def download(self, values, start, end, mast=M6):
        return self.card_call([("file", "data"), ("message", "children")], [("button", "n_clicks", 1)],
                              state=[("mast", "value", mast), ("loggers", "value", values),
                                     ("from", "value", start), ("to", "value", end),
                                     ("masts", "data", self.catalogue)])

    def measurements(self):
        return [(path.rsplit("/", 1)[-1], selector(p), p["start"], p["end"])
                for path, p in self.server.requests if "/measurements/" in path]


class LayoutTest(DownloadCardCase):
    def test_layout(self):
        """the card sits in station-cards below the tabs: title, year dropdowns, the "all" box (ticked) and logger checklist, the button, a message and a dcc.Download"""
        by_id = {json.dumps(c["props"]["id"], sort_keys=True): c for c in components(self.layout)
                 if c["props"].get("id") is not None}
        station = by_id[json.dumps("station-cards")]
        ids = ids_of(station)
        self.assertIn(card_id("download", SCOPE), ids)
        for part in ("from", "to", "all", "loggers", "button", "message", "file"):
            self.assertIn(part_id(part), ids)
        self.assertEqual(by_id[json.dumps(part_id("file"), sort_keys=True)]["type"], "Download")
        self.assertEqual(by_id[json.dumps(part_id("all"), sort_keys=True)]["props"]["value"], ["all"])
        self.assertIn(texts.CARD_TITLES["download"], text_of(station))
        self.assertNotIn(texts.CARD_PLACEHOLDER, text_of(station))
        self.assertEqual(download.NAME, "download")

    def test_layout_module(self):
        """layout(scope, tab) works for any scope (dict ids carry the scope); the page's station_cards uses it once registered"""
        card = download.layout("X")
        self.assertEqual(card.id, card_id("download", "X"))
        with mock.patch.dict(tabs.MODULES, {"download": download}):
            ids = [getattr(c, "id", None) for c in layout.station_cards()._traverse()]
        self.assertIn(part_id("button"), ids)

    def test_budget(self):
        """the budget: PageContext.download_budget_s when given, else DOWNLOAD_TIME_BUDGET_S of the settings (read at each download)"""
        self.assertEqual(download.budget(PageContext(client=None, url_prefix="", download_budget_s=3.0)), 3.0)
        self.set_settings(download_time_budget_s=12.5)
        self.assertEqual(download.budget(PageContext(client=None, url_prefix="")), 12.5)


class TicksTest(DownloadCardCase):
    def test_ticks(self):
        """loggers arrive: all and "All" ticked; unticking one unticks "All"; "All" ticks all or none (as v2)"""
        both = [TEKBOX_M6, CAMPBELL_M6]
        opts, value, all_ = self.ticks([], [], "masts.data")
        self.assertEqual([o["value"] for o in opts], both)
        self.assertEqual((value, all_), (both, ["all"]))
        _, value, all_ = self.ticks(["all"], [CAMPBELL_M6], self.changed("loggers", "value"))
        self.assertEqual((value, all_), ([CAMPBELL_M6], []))
        _, value, all_ = self.ticks(["all"], [CAMPBELL_M6], self.changed("all", "value"))
        self.assertEqual((value, all_), (both, ["all"]))
        _, value, all_ = self.ticks([], both, self.changed("all", "value"))
        self.assertEqual((value, all_), ([], []))
        self.assertEqual(self.server.requests, [])

    def test_ticks_same_as_v2(self):
        """the card's ticks equal v2's download_ticks for every trigger; no mast: nothing to tick"""
        mast = v2_callbacks.find_mast(self.catalogue, M6)
        for all_value, values, trig, v2_trig in ((["all"], [TEKBOX_M6], "loggers", "download-loggers"),
                                                 ([], [TEKBOX_M6], "all", "download-all"),
                                                 (["all"], [], None, None)):
            changed = self.changed(trig, "value") if trig else "masts.data"
            self.assertEqual(list(self.ticks(all_value, values, changed)),
                             list(v2_callbacks.download_ticks(v2_trig, mast, all_value, values)))
        self.assertEqual(self.ticks(["all"], [], "masts.data", mast=None), ([], [], []))
        self.assertIsNone(download.trigger_name("masts"))

    def test_years(self):
        """the year dropdowns follow the ticked loggers (NUKI-SIS-M9: 2024-2026; the Campbell only: 2026; none: empty)"""
        self.assertEqual(self.years([TEKBOX_M9, CAMPBELL_M9], "NUKI-SIS-M9"), ([2024, 2025, 2026], 2024, 2026))
        self.assertEqual(self.years([CAMPBELL_M9], "NUKI-SIS-M9"), ([2026], 2026, 2026))
        self.assertEqual(self.years([], "NUKI-SIS-M9"), ([], None, None))
        self.assertEqual(self.server.requests, [])


class ExportTest(DownloadCardCase):
    def test_send_bytes(self):
        """the button returns dcc.send_bytes data: an xlsx of NUKI-SIS-M6 All loggers (v2's sheets), named nuki_NUKI-SIS-M6_2026-2026.xlsx, and a message with its name"""
        r = self.download([TEKBOX_M6, CAMPBELL_M6], 2026, 2026)
        data = r[("file", "data")]
        self.assertEqual(data["filename"], "nuki_NUKI-SIS-M6_2026-2026.xlsx")
        self.assertTrue(data["base64"])
        self.assertEqual(data["type"], v2_callbacks.XLSX_TYPE)
        wb = open_xlsx(base64.b64decode(data["content"]))
        self.assertEqual(wb.sheetnames, M6_SHEETS)
        self.assertIn("nuki_NUKI-SIS-M6_2026-2026.xlsx", text_of(r[("message", "children")]))

    def test_request_pattern(self):
        """the request pattern of v2's download: /raw then /daily of the Tekbox, then of the Campbell, each for its days only; never two in flight"""
        self.server.delay = 0.05
        try:
            self.download([TEKBOX_M6, CAMPBELL_M6], 2026, 2026)
        finally:
            self.server.delay = 0.0
        self.assertEqual(self.measurements(), [
            ("raw", TEKBOX_M6, "2026-09-01T00:00:00Z", "2026-09-05T23:59:59Z"),
            ("daily", TEKBOX_M6, "2026-09-01T00:00:00Z", "2026-09-05T23:59:59Z"),
            ("raw", CAMPBELL_M6, "2026-10-01T00:00:00Z", "2026-10-05T23:59:59Z"),
            ("daily", CAMPBELL_M6, "2026-10-01T00:00:00Z", "2026-10-05T23:59:59Z")])
        self.assertEqual(self.server.max_in_flight, 1)

    def test_too_large(self):
        """DOWNLOAD_TIME_BUDGET_S used up (slow stub): no file, the "too large" text, no request after the budget"""
        self.set_settings(download_time_budget_s=0.4)
        self.server.delay = 0.25
        try:
            r = self.download([TEKBOX_M6, CAMPBELL_M6], 2026, 2026)
        finally:
            self.server.delay = 0.0
        self.assertNotIn(("file", "data"), r)
        self.assertIn(v2_texts.DOWNLOAD_TOO_LARGE, text_of(r[("message", "children")]))
        self.assertEqual(len(self.api_requests("measurements/raw")), 1)

    def test_no_logger(self):
        """no logger ticked: no file, a warning, no request"""
        r = self.download([], 2026, 2026)
        self.assertNotIn(("file", "data"), r)
        self.assertIn(v2_texts.DOWNLOAD_CHOOSE_LOGGERS, text_of(r[("message", "children")]))
        self.assertEqual(self.server.requests, [])

    def test_running(self):
        """the download callback disables the button while it runs (running=)"""
        deps = self.http.get(v3.URL_PREFIX + "_dash-dependencies").get_json()
        cb = next(d for d in deps if '"part":"file"' in d["output"])
        button = json.dumps({"card": "download", "part": "button", "scope": ["MATCH"]}, separators=(",", ":"))
        running = cb.get("running") or {}
        self.assertEqual(running.get("running", {}).get(f"{button}.disabled"), True)
        self.assertEqual(running.get("runningOff", {}).get(f"{button}.disabled"), False)


if __name__ == "__main__":
    unittest.main()
