Review page of the logger program V0.1 bug corrections for NUKI Masts 6, 7 and 9.

Self-contained static page (index.html + data.json + plotly.min.js), served by
app/v2/__init__.py at /app/nuki/v2/v0p1-review/ (only these three files are served).
Generated from the monitoring_db V0.1 analysis on 2026-12-03.
Not in app/v2/assets/: Dash would load every .js there into the V2 page.

plotly.min.js: plotly.js v3.6.0, copied from the plotly 6.8.0 Python package
(plotly/package_data/plotly.min.js) of the webapp_nuki image. The page was written
against plotly.js 2.35; no API it uses is removed in 3.x. No third-party requests.
