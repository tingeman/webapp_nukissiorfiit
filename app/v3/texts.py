"""Texts of the v3 page (docs/plan/PLAN_v3-layout.md): one place for its wording, as
app/v2/texts.py for the v2 page. The controls (mast, logger, period, Daily/Full) are v2's
(``v2.layout.controls``) and keep v2's texts; the API problems are v2's too (``str(ApiError)``).

Templates use str.format fields; the field names are part of the interface.
"""
from v2 import texts as _v2

# ---- page -----------------------------------------------------------------------------------
TITLE = _v2.TITLE
PAGE_TITLE = "Nukissiorfiit masts (new layout, under construction)"
SUBTITLE = _v2.SUBTITLE
BADGE = "Under construction"
# the banner at the top: BANNER, then a link (BANNER_LINK) to the current page
BANNER = ("This page is under construction: a new layout with one tab per installation of "
          "the station. It is incomplete and may change or break at any time.")
BANNER_LINK = "Go to the current page."
FOOTER = _v2.FOOTER

# ---- messages -------------------------------------------------------------------------------
MODEL_UNAVAILABLE = "The installations of this station could not be loaded. {reason}"

# ---- installation tabs ----------------------------------------------------------------------
TABS_EMPTY = "Choose a mast to see its installations."
# the tab label: {label} the installation's name or identifier, {kind} KIND_LABELS[kind]
TAB_LABEL = "{label} · {kind}"
KIND_LABELS = {"borehole": "Borehole", "mast": "Mast"}
KIND_OTHER = "{kind}"            # a kind not in KIND_LABELS ({kind} capitalized)
KIND_UNKNOWN = "Installation"    # no kind at all
TAB_DEVICES = "Recording devices"
# under the tabs while some are disabled (a single logger is selected)
TABS_DISABLED = ("Greyed-out tabs: the selected logger recorded nothing there. Choose "
                 "\"All loggers\" to see them.")
# the header of a tab's content
TAB_COMMISSIONED = "Installed {start}."
TAB_DECOMMISSIONED = "Decommissioned: in use {start} to {end}."
TAB_DATE_UNKNOWN = "?"
TAB_NOT_RECORDED = "The selected logger recorded nothing at this installation."
TAB_DEVICES_INTRO = ("The loggers of this station: their health (battery, ...) and the sensors "
                     "that belong to no installation.")

# ---- cards ----------------------------------------------------------------------------------
# the title of each card (by card name, see v3/cards/__init__.py)
CARD_TITLES = {
    "gt_timeseries": "Ground temperature",
    "gt_profile": "Ground temperature profile",
    "trumpet": "Annual trumpet plot",
    "generic_lines": "Time series",
    "devices": "Recording devices",
    "download": "Download",
}
CARD_PLACEHOLDER = "This card is under construction."
CARD_LOADING = "Loading the data…"      # a card while its tab's data is being loaded

# ---- tab data (v3/cards/data.py) -----------------------------------------------------------------
TAB_NO_DATA = "No data at this installation between {start} and {end}."
# Full: the kind of the extra /daily request in the info line (v2: INFO_KIND_PROFILE)
INFO_KIND_DAILY = "daily, for the profile and the trumpet plot"

# ---- borehole cards (T5) ----------------------------------------------------------------------
GT_NO_DATA = "No ground temperature data at this installation in the chosen period."
PROFILE_NO_GROUND = ("No ground temperature data at this installation in the chosen period, so "
                     "there is no profile.")
TRUMPET_YEAR = "Hydrological year (1 August to 31 July)"
TRUMPET_NO_DATA = ("No ground temperature data at this installation in the chosen period, so "
                   "there is no trumpet plot.")
TRUMPET_NO_YEAR = ("The trumpet plot needs a whole hydrological year (1 August to 31 July) of "
                   "daily data; the data loaded runs from {start} to {end}. Choose a longer "
                   "period (in Daily mode: Full loads at most one year).")
TRUMPET_ERROR = "The daily data for the trumpet plot could not be loaded. {reason}"

# ---- download card (station level, below the tabs) -------------------------------------------
# v2's wording: the same form, and v2.download / v2.callbacks.download_file write the messages
DOWNLOAD_INTRO = _v2.DOWNLOAD_INTRO
DOWNLOAD_FROM = _v2.DOWNLOAD_FROM
DOWNLOAD_TO = _v2.DOWNLOAD_TO
DOWNLOAD_LOGGERS = _v2.DOWNLOAD_LOGGERS
DOWNLOAD_ALL = _v2.DOWNLOAD_ALL
DOWNLOAD_BUTTON = _v2.DOWNLOAD_BUTTON
DOWNLOAD_RUNNING = _v2.DOWNLOAD_RUNNING
