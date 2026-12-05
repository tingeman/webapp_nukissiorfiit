"""Generic line panels: every time series of an installation or a recording device (v3,
PLAN_v3-layout_COMPLETE.md T4), for the mast/generic tab and the Recording devices tab.

    panels(series)                          -> [figures.Row], one panel per unit group
    figure(panels_, mode, revision, ...)    -> (figure, trace keys, bin seconds)

``series``: the ``series`` dict of an api_client DailyResult/RawResult, or of join.join (the
same input as ``figures.rows``). Panels, top to bottom, each left out without data:

- the known quantities, grouped as on the v2 page, except that all inclination angles share
  one panel (X/Y, Roll/Pitch): ground temperature, air temperature, relative humidity,
  barometric pressure (kPa), inclination, compass heading, sensor temperature, battery voltage;
- every other series, grouped by (datatype, unit) in first-appearance order, titled
  "<datatype> (<unit>)" (or by series name without a datatype).

``figure`` is ``timeseries.figure`` (linked x, optional comparison row) with the min/max band
on by default in daily mode (``band=True``): mean line, band of the daily min and max, hover
as on v2. Full mode (``mode="raw"``): one thinned line per series, as on v2.
"""
from __future__ import annotations

from v2 import api_client, figures, texts as v2_texts

from . import timeseries

# ---- user-visible texts (move to v3.texts when it exists) -------------------------------------
PANEL_INCLINATION = "Inclination"
PANEL_OTHER = "{name} ({unit})"         # a series outside the known quantities
PANEL_OTHER_NO_UNIT = "{name}"


def _known(series: dict) -> list:
    """[(key, title, items)] of the known quantities, in page order."""
    return [
        ("ground", v2_texts.ROW_GROUND, api_client.ground_temperature(series)),
        ("air", v2_texts.ROW_AIR, api_client.weather(series, "AirTemp")),
        ("humidity", v2_texts.ROW_HUMIDITY, api_client.weather(series, "RelHum")),
        ("pressure", v2_texts.ROW_PRESSURE, api_client.weather(series, "BarometricPressure")),
        ("inclination", PANEL_INCLINATION, api_client.inclination(series)),
        ("heading", v2_texts.ROW_HEADING, api_client.heading(series)),
        ("sensor_temperature", v2_texts.ROW_SENSOR_TEMPERATURE, api_client.sensor_temperature(series)),
        ("battery", v2_texts.ROW_BATTERY, api_client.battery(series)),
    ]


def _label(details: dict, key: str) -> str:
    name = details.get("timeseries_name") or key
    sensor = details.get("sensor_name")
    return f"{sensor} {name}" if sensor and sensor != name else name


def panels(series: dict) -> list:
    """The panels (figures.Row) of a series dict; see the module doc."""
    out, used = [], set()
    for key, title, items in _known(series):
        used.update(s.key for s in items)
        items = [s for s in items if len(s.series.time)]
        if items:
            out.append(figures.Row(key, title, items[0].unit, items, tall=(key == "ground")))
    groups: dict = {}
    for key, s in series.items():
        if key in used:
            continue
        d = s.details or {}
        unit = d.get("unit")
        name = d.get("datatype") or d.get("timeseries_name") or key
        groups.setdefault((name, unit), []).append(
            api_client.Selected(key, _label(d, key), unit, s))
    for (name, unit), items in groups.items():
        items = [s for s in items if len(s.series.time)]
        if not items:
            continue
        title = (PANEL_OTHER.format(name=name, unit=figures.unit_text(unit)) if unit
                 else PANEL_OTHER_NO_UNIT.format(name=name))
        out.append(figures.Row(f"other:{name}:{unit or ''}", title, unit, items))
    return out


def figure(panels_: list, mode: str, revision: str, comparison=(), band: bool = True,
           window=None, max_points=None, changes=None, x_range=None):
    """(figure, trace keys, bin seconds) of the panels; see ``timeseries.figure``."""
    return timeseries.figure(panels_, mode, revision, comparison=comparison, band=band,
                             window=window, max_points=max_points, changes=changes,
                             x_range=x_range)
