"""Unit tests of the wiring of the v3 page's pattern-matching callbacks (PLAN_v3-layout_COMPLETE.md T10
review, finding 8): what Dash's renderer does with them in the browser, emulated against the
layout that each tab's content (and the per-tab stores) really make.

The renderer (dash-renderer, ``getUnfilteredLayoutCallbacks``, ``executeCallback``) resolves a
MATCH callback for a new layout chunk from every component of the chunk that is one of its
Outputs (unless the callback has ``prevent_initial_call``) or one of its Inputs (then from its
first single Output, which must exist). A resolved callback whose Inputs are all missing is
skipped; one with some Inputs missing, or with a missing State or Output, throws a
ReferenceError ("A nonexistent object was used in an Input of a Dash callback"), which stops
the callback chain: no tab loads. The request, tab and key stores exist in every tab, so a
callback with one of them must not need a component that only some tabs have.

Each test's docstring is its name in the test output ("unit: v3_wiring: <docstring>")."""
import json
import unittest

from test_v3_borehole import BoreholeCase, sid  # noqa: E402
from test_v3_page import ALL_M9, components  # noqa: E402

import v3  # noqa: E402
from v3 import tabs  # noqa: E402
from v3.cards import data  # noqa: E402


def _key(i) -> str:
    return json.dumps(i, sort_keys=True, separators=(",", ":")) if isinstance(i, dict) else i


def _outputs(output: str) -> list:
    """[(id, property)] of a dependency's "output" string (multi-output: "..a.p...b.q..")."""
    if output.startswith("..") and output.endswith(".."):
        parts = output[2:-2].split("...")
    else:
        parts = [output]
    out = []
    for p in parts:
        ident, prop = p.rsplit(".", 1)
        out.append((json.loads(ident) if ident.startswith("{") else ident, prop.split("@")[0]))
    return out


def _dep(d) -> tuple:
    return (json.loads(d["id"]) if d["id"].startswith("{") else d["id"]), d["property"]


def _is_multi(pattern) -> bool:
    return isinstance(pattern, dict) and any(v in (["ALL"], ["ALLSMALLER"]) for v in pattern.values())


def _match_vals(pattern, concrete):
    """The MATCH values ({key: value}) if ``concrete`` matches the ``pattern`` id, else None."""
    if isinstance(pattern, str) or isinstance(concrete, str):
        return {} if pattern == concrete else None
    if set(pattern) != set(concrete):
        return None
    vals = {}
    for k, v in pattern.items():
        if v == ["MATCH"]:
            vals[k] = concrete[k]
        elif v in (["ALL"], ["ALLSMALLER"]):
            continue
        elif v != concrete[k]:
            return None
    return vals


def _instance(pattern, vals):
    if isinstance(pattern, str):
        return pattern
    return {k: (vals.get(k) if v == ["MATCH"] else v) for k, v in pattern.items()}


class WiringTest(BoreholeCase):
    def deps(self):
        return self.http.get(v3.URL_PREFIX + "_dash-dependencies").get_json()

    def ids(self, tree) -> set:
        return {_key(c["props"]["id"]) for c in components(tree) if c["props"].get("id") is not None}

    def check_chunk(self, chunk_ids: set, universe: set, label: str, content: bool = True):
        """The renderer's resolution for a new chunk (module docstring): every resolved,
        not skipped callback finds all its Inputs, States and Outputs; and (``content``, a
        tab's content) no callback skipped for missing Inputs has an Output in the chunk: the
        renderer then excludes that Output, and with it every callback that listens only to
        it (the request store: the tab's gate and load)."""
        problems = []
        for d in self.deps():
            outs = _outputs(d["output"])
            ins = [_dep(i) for i in d["inputs"]]
            states = [_dep(s) for s in d.get("state") or []]
            if not any(isinstance(i, dict) for i, _ in outs + ins + states):
                continue
            prevent = d.get("prevent_initial_call") is True
            triggers = [(o, "output") for o, _ in outs if not prevent] + [(i, "input") for i, _ in ins]
            for comp in chunk_ids:
                concrete = json.loads(comp) if comp.startswith("{") else comp
                for pattern, how in triggers:
                    vals = _match_vals(pattern, concrete)
                    if vals is None:
                        continue
                    if how == "input":      # resolved from the first single Output
                        first = next(o for o, _ in outs if not _is_multi(o))
                        if _key(_instance(first, vals)) not in universe:
                            continue
                    present = [_key(_instance(i, vals)) in universe for i, _ in ins if not _is_multi(i)]
                    if present and not any(present):    # all Inputs missing: skipped by the renderer
                        hidden = [o for o, _ in outs if _key(_instance(o, vals)) in chunk_ids]
                        if content and hidden:
                            problems.append(f"{label}: {d['output'][:90]} via {comp}: skipped (Inputs missing), "
                                            f"so its Outputs in the content are excluded: {hidden}")
                        continue
                    missing = [(kind, _instance(x, vals)) for kind, group in (("Input", ins), ("State", states),
                                                                             ("Output", outs))
                               for x, _ in group if not _is_multi(x) and _key(_instance(x, vals)) not in universe]
                    if missing:
                        problems.append(f"{label}: {d['output'][:90]} via {comp}: missing {missing}")
        self.assertEqual(sorted(set(problems)), [], "\n".join(sorted(set(problems))))

    def test_every_tab_wiring(self):
        """every tab of Mast 9 (each installation and Recording devices): each pattern-matching callback that its content or the tab stores resolve finds all its MATCH Inputs, States and Outputs (no ReferenceError in the browser)"""
        model = self.model()
        page = self.ids(json.loads(self.http.get(v3.URL_PREFIX + "_dash-layout").get_data(as_text=True)))
        r = self.post("make_stores", [("tab-stores", "children"), ("tab-stores-rev", "data")],
                      [("model", "data", model)])
        stores = self.ids(r["tab-stores"]["children"])
        self.check_chunk(stores, page | stores, "tab-stores", content=False)
        scopes = [it["scope"] for it in tabs.tab_items(model, ALL_M9)]
        self.assertIn(tabs.DEVICES, scopes)
        self.assertGreaterEqual(len(scopes), 4)
        for scope in scopes:
            content = self.ids(self.show(model, scope))
            self.assertIn(_key(data.request_id(scope)), content, scope)
            self.check_chunk(content, page | stores | content, scope)

    def test_checker_catches_input_only_in_some_tabs(self):
        """the check itself: a callback with the request store as an Output and a card's component as an Input (finding 8's devices picker) is reported for the other tabs"""
        bad = [{"output": '..{"card":"devices","part":"device","scope":["MATCH"]}.options...'
                          '{"card":"tab-request","scope":["MATCH"]}.data..',
                "inputs": [{"id": '{"card":"tab-request","scope":["MATCH"]}', "property": "data"},
                           {"id": '{"card":"devices","part":"device","scope":["MATCH"]}', "property": "value"}],
                "state": [], "prevent_initial_call": False}]
        self.deps = lambda: bad
        chunk = {_key(data.request_id("B1"))}
        with self.assertRaises(AssertionError):
            self.check_chunk(chunk, chunk, "B1")
        # the picker as the only Input: skipped on B1, which excludes the request store
        bad[0]["inputs"] = bad[0]["inputs"][1:]
        with self.assertRaises(AssertionError):
            self.check_chunk(chunk, chunk, "B1")

    def test_logger_kept_across_tabs(self):
        """the logger choice (All loggers by default) stays when switching tabs: only a mast change sets the logger; the new tab's request has it and loads at once"""
        deps = self.deps()
        setters = [d for d in deps if any(o == ("logger", "value") for o in _outputs(d["output"]))]
        self.assertEqual(len(setters), 1)
        self.assertEqual([_dep(i) for i in setters[0]["inputs"]], [("mast", "value")])
        model = self.model()
        scopes = [it["scope"] for it in tabs.tab_items(model, ALL_M9)]
        for scope in scopes[:2]:
            req, r = self.open(model, scope)        # the logger dropdown's value, as the browser sends it
            self.assertEqual(req["logger"], ALL_M9)
            self.assertEqual(req["mode"], "daily")
            self.assertIn(sid(data.store_id(scope)), r)         # loaded at once
            self.assertTrue(self.stores[scope]["parts"])
        self.assertTrue(ALL_M9.startswith("all:"))


if __name__ == "__main__":
    unittest.main()
