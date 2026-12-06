"""Unit tests of the plot style settings of the v3 page (app/v3/plots/style.py,
docs/plan/PLAN_v3-trumpet.md T8): the PlotStyle class, its instances for the profile and the
trumpet (one shared base, so the two plots stay aligned side by side), the scale, and that the
figures and graph containers use them; v2's profile is unchanged. No Dash callbacks, no HTTP.
Each test's docstring is its name in the test output ("unit: v3_style: <docstring>")."""
import dataclasses
import unittest

import support  # noqa: F401  (sets up sys.path)

from v2 import figures as v2_figures  # noqa: E402
from v3 import texts  # noqa: E402
from v3.plots import profile, style, trumpet  # noqa: E402
from v3.plots.style import PROFILE_STYLE, SQUARE_BASE, TRUMPET_STYLE, Margin, PlotStyle  # noqa: E402

FONT_FIELDS = ("tick_font", "title_font", "legend_font", "legend_title_font")


def a_store():
    """A small profile store, as v2.profile.store_data makes it (two depths, two days)."""
    return {"keys": ["a", "b"], "labels": ["-0.10 m", "-0.50 m"], "depths": [0.1, 0.5], "first": 100, "n": 2,
            "depth_max": 0.5, "x_range": [-5.0, 5.0], "window": 365}


def a_trumpet():
    return {"period": "2022–2023", "depths": [0.1, 0.5], "max": [5.0, 2.0], "min": [-8.0, -3.0],
            "mean": [-1.0, -0.5], "alt": 0.3, "zaa": None, "complete": True, "valid_days": [365, 365],
            "days_in_year": 365, "mode": "means"}


class PlotStyleTest(unittest.TestCase):
    def test_instances_share_the_base(self):
        """PROFILE_STYLE and TRUMPET_STYLE keep SQUARE_BASE's height, aspect and margins (the plots line up side by side); only fonts may differ"""
        for st in (PROFILE_STYLE, TRUMPET_STYLE):
            self.assertEqual((st.height, st.aspect, st.margin), (SQUARE_BASE.height, SQUARE_BASE.aspect, SQUARE_BASE.margin))
            self.assertEqual(st.max_width, SQUARE_BASE.max_width)
            self.assertEqual(st.graph_style(), SQUARE_BASE.graph_style())
            self.assertEqual(st.layout(), SQUARE_BASE.layout())
        diff = {f.name for f in dataclasses.fields(PlotStyle)
                if getattr(PROFILE_STYLE, f.name) != getattr(TRUMPET_STYLE, f.name)}
        self.assertLessEqual(diff, set(FONT_FIELDS))

    def test_values(self):
        """T8: SCALE 0.75 of T6's 600 x 750: 450 px tall, at most 562 px wide (aspect 0.8); margins l70 r20 t70 b20; fonts as before T8: ticks 13, axis titles 16 (Plotly's 1.2 x the layout font), legend 12 (profile) / 13 (trumpet), legend title 13"""
        self.assertEqual(style.SCALE, 0.75)
        self.assertEqual(style.BASE_HEIGHT, 600)
        self.assertEqual((SQUARE_BASE.height, SQUARE_BASE.max_width, SQUARE_BASE.aspect), (450, 562, 0.8))
        self.assertEqual(SQUARE_BASE.margin, Margin(l=70, r=20, t=70, b=20))
        self.assertEqual(SQUARE_BASE.margin.as_dict(), {"l": 70, "r": 20, "t": 70, "b": 20})
        self.assertEqual([getattr(PROFILE_STYLE, f) for f in FONT_FIELDS], [13, 16, 12, 13])
        self.assertEqual([getattr(TRUMPET_STYLE, f) for f in FONT_FIELDS], [13, 16, 13, 13])
        unscaled = SQUARE_BASE.scaled(1 / style.SCALE)
        self.assertEqual((unscaled.height, unscaled.max_width), (600, 750))

    def test_scale_changes_size_not_fonts(self):
        """scaled(): the height and so the max width change; aspect, margins and fonts stay"""
        big = PROFILE_STYLE.scaled(2.0)
        self.assertEqual((big.height, big.max_width), (900, 1125))
        for f in ("aspect", "margin") + FONT_FIELDS:
            self.assertEqual(getattr(big, f), getattr(PROFILE_STYLE, f))
        self.assertEqual(PROFILE_STYLE.height, 450)                 # the original unchanged

    def test_frozen(self):
        """the instances are frozen: an override (R17) is a new instance (dataclasses.replace)"""
        with self.assertRaises(dataclasses.FrozenInstanceError):
            PROFILE_STYLE.height = 1                                # type: ignore[misc]
        with self.assertRaises(dataclasses.FrozenInstanceError):
            SQUARE_BASE.margin.l = 1                                # type: ignore[misc]
        other = dataclasses.replace(PROFILE_STYLE, tick_font=15)
        self.assertEqual((other.tick_font, PROFILE_STYLE.tick_font), (15, 13))

    def test_helpers(self):
        """layout(), axis_fonts(), legend_fonts(), graph_style(): the Plotly and CSS fragments"""
        st = PlotStyle(height=300, aspect=1.2, margin=Margin(1, 2, 3, 4), tick_font=10, title_font=11,
                       legend_font=8, legend_title_font=9)
        self.assertEqual(st.max_width, 250)
        self.assertEqual(st.layout(), {"height": 300, "margin": {"l": 1, "r": 2, "t": 3, "b": 4}})
        self.assertEqual(st.axis_fonts("T"), {"tickfont": {"size": 10}, "title": {"text": "T", "font": {"size": 11}}})
        self.assertEqual(st.legend_fonts(), {"font": {"size": 8}})
        self.assertEqual(st.legend_fonts("L"), {"font": {"size": 8}, "title": {"text": "L", "font": {"size": 9}}})
        self.assertEqual(st.graph_style(), {"height": "300px", "maxWidth": "250px"})


class FiguresUseStyleTest(unittest.TestCase):
    def assert_styled(self, layout: dict, st: PlotStyle, legend_title: bool):
        self.assertEqual(layout["height"], st.height)
        self.assertEqual(dict(layout["margin"]), st.margin.as_dict())
        for ax in ("xaxis", "yaxis"):
            self.assertEqual(dict(layout[ax]["tickfont"]), {"size": st.tick_font})
            self.assertEqual(dict(layout[ax]["title"]["font"]), {"size": st.title_font})
        self.assertEqual(dict(layout["legend"]["font"]), {"size": st.legend_font})
        if legend_title:
            self.assertEqual(dict(layout["legend"]["title"]["font"]), {"size": st.legend_title_font})

    def test_profile(self):
        """the profile template: PROFILE_STYLE's height, margins and fonts (or a style given, R17), the axis titles kept; v2's template unchanged (460 px, PROFILE_MARGIN, no tick or title fonts, legend 12, no depth_sign)"""
        lay = profile.spec(a_store(), "r")["layout"]
        self.assert_styled(lay, PROFILE_STYLE, legend_title=False)
        self.assertEqual((lay["xaxis"]["title"]["text"], lay["yaxis"]["title"]["text"]),
                         (texts.PROFILE_XAXIS, texts.PROFILE_YAXIS))
        other = dataclasses.replace(PROFILE_STYLE, height=300, tick_font=9, title_font=10, legend_font=8,
                                    margin=Margin(50, 10, 60, 10))
        self.assert_styled(profile.spec(a_store(), "r", style=other)["layout"], other, legend_title=False)
        v2 = v2_figures.profile_spec(a_store(), "r")
        self.assertNotIn("depth_sign", v2)
        v2_lay = v2["layout"]
        self.assertEqual((v2_lay["height"], v2_lay["margin"]), (460, v2_figures.PROFILE_MARGIN))
        self.assertEqual(v2_lay["legend"]["font"], {"size": 12})
        for ax in ("xaxis", "yaxis"):
            self.assertNotIn("tickfont", v2_lay[ax])
            self.assertEqual(set(v2_lay[ax]["title"]), {"text"})

    def test_trumpet(self):
        """the trumpet figure: TRUMPET_STYLE's height, margins and fonts (or a style given, R17); without data the placeholder has the style's height"""
        lay = trumpet.trumpet_figure(a_trumpet(), "h", [-10, 10], 0.5).to_plotly_json()["layout"]
        self.assert_styled(lay, TRUMPET_STYLE, legend_title=True)
        self.assertEqual(lay["font"]["size"], 13)               # the layout font (annotations) as before
        self.assertEqual(lay["legend"]["title"]["text"], trumpet.legend_title(a_trumpet(), "h"))
        self.assertEqual((lay["xaxis"]["title"]["text"], lay["yaxis"]["title"]["text"]),
                         (trumpet.TR_XAXIS, trumpet.TR_YAXIS))
        self.assertEqual(trumpet.TR_HEIGHT, TRUMPET_STYLE.height)
        other = dataclasses.replace(TRUMPET_STYLE, height=300, tick_font=9, title_font=10, legend_font=8,
                                    legend_title_font=7)
        self.assert_styled(trumpet.trumpet_figure(a_trumpet(), "h", None, 0.5, style=other).to_plotly_json()["layout"],
                           other, legend_title=True)
        self.assertEqual(trumpet.trumpet_figure(None, "h", None, None, style=other).layout.height, 300)
        self.assertEqual(trumpet.trumpet_figure(None, "h", None, None).layout.height, TRUMPET_STYLE.height)


if __name__ == "__main__":
    unittest.main()
