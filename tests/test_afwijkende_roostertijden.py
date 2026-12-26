"""Regressies voor de tijdelijke, generieke zaterdagindeling van het Barrooster."""
import unittest
from unittest.mock import patch
from urllib.parse import urlparse

import pandas as pd
from openpyxl import load_workbook

from test_jaarwisseling import app

NORMAL = (
    ("07:30", "10:00"), ("10:00", "12:30"), ("12:30", "15:00"),
    ("15:00", "17:30"), ("17:30", "20:00"), ("20:00", "22:30"),
)
SPECIAL = (("07:30", "10:00"), ("10:00", "14:00"), ("14:00", "17:00"),
           ("17:00", "20:00"), ("20:00", "22:30"))
DATES = ("2026-12-26", "2027-01-02", "2027-01-09")


def duty(date, start, end, name):
    return {"naam": name, "datumvanaf": f"{date}T{start}:00+01:00",
            "datumtot": f"{date}T{end}:00+01:00",
            "tijdvanaf": start, "tijdtot": end}


def match(date, start, name):
    return {"wedstrijddatum": f"{date}T{start}:00+01:00", "thuisteam": name,
            "thuisteamclubrelatiecode": app.CKC_CLUBRELATIECODE,
            "uitteam": "Testtegenstander", "uitteamclubrelatiecode": "TEST",
            "accommodatie": app.CKC_ACCOMMODATIE}


def activity(date, start, name, all_day=False):
    return {"datumvan": f"{date}T{start}:00+01:00", "activiteit": name, "heledag": all_day}


def saturday_slots(sheet, col):
    """Lees de tijdsindeling en inhoud op zaterdag voor één Excel-weekkolom."""
    header = next(cell.row for cell in list(sheet.columns)[col - 1]
                  if str(cell.value).startswith("Zaterdag ("))
    slots = {}
    current = None
    for row in range(header + 1, sheet.max_row + 1):
        value = sheet.cell(row, col).value
        if str(value).startswith("Zondag ("):
            break
        start = sheet.cell(row, 2).value
        end = sheet.cell(row, 3).value
        if start is not None and end is not None:
            current = (start, end)
            slots[current] = []
        if current is not None and value is not None:
            slots[current].append(value)
    return slots


class AfwijkendeRoostertijdenTests(unittest.TestCase):
    def make_workbook(self, today, labels, *, temporary, bar_only=False, dates=DATES, days_ahead=22):
        if temporary:
            bar = [duty(date, start, end, name)
                   for date in dates
                   for start, end, name in [
                       ("10:00", "14:00", f"Dienst A {date}"),
                       ("14:00", "17:00", "Afgeschermd"),
                       ("17:00", "20:00", f"Dienst C {date}"),
                       ("07:30", "10:00", f"Vroege dienst {date}")]]
            activities = [
                activity("2027-01-02", "17:00", "Activiteit C"),
                activity("2027-01-02", "00:00", "Hele dag", True),
                activity("2027-01-02", "23:00", "Buiten openingstijd"),
            ]
        else:
            bar = [duty(date, "07:30", "10:00", f"Normaal-{date}") for date in dates]
            activities = [activity("2027-01-09", "11:00", "Normale activiteit")]
        ck = [duty(date, "07:30", "10:00", f"CK-{date}") for date in dates]
        matches = [match("2027-01-02", "14:00", "Wedstrijd B")]
        manual = "\n".join(
            f"{date} {start} {loc} {name}"
            for date in dates for start, loc, name in [
                ("10:00", "bar", "Notitie A"), ("14:00", "bar", "Notitie B"),
                ("17:00", "bar", "Notitie C"), ("07:30", "bar", "Normale notitie"),
                ("07:30", "ck", "CK-notitie")]
        )
        overrides = {(date, "14:00", "bar"): [f"Dienst B {date}"] for date in dates}

        def fake_http(url, debug=False, stats=None):
            path = urlparse(url).path
            if path == "/programma":
                return matches, []
            if path == "/verenigingsactiviteiten":
                return activities, []
            self.fail(f"Onverwachte Sportlink-bron: {path}")

        clock = pd.Timestamp(today)
        with patch("requests.sessions.Session.request", side_effect=AssertionError("Geen netwerk in tests")), \
             patch.object(app, "now_naive_in_tz", return_value=clock), \
             patch.object(app, "now_aware_in_tz", return_value=clock.tz_localize(app.TZ)), \
             patch.object(app, "WEEK_LABEL", labels), \
             patch.object(app, "http_get_json", side_effect=fake_http), \
             patch.object(app, "load_afgeschermd_overrides_from_dropbox",
                          return_value=(overrides, [], None, [])):
            bar_df = app.filter_from_current_week(app.normalize_dataframe(bar, app.TZ), app.TZ)
            ck_df = app.filter_from_current_week(app.normalize_dataframe(ck, app.TZ), app.TZ)
            result = app.make_excel(
                bar_df, ck_df, app.parse_manual_text(manual), days_ahead=days_ahead,
                add_ck_sheet=not bar_only, add_activities_sheet=not bar_only,
            )
        workbook = load_workbook(result[0])
        self.addCleanup(workbook.close)
        self.assertEqual(result[1], [])  # geen extra zaterdagdiensten
        self.assertEqual(result[2], [])  # geen geplande diensten verloren
        return workbook

    def check_temporary_export(self, today, labels, expected_dates, *, bar_only=False):
        workbook = self.make_workbook(today, labels, temporary=True, bar_only=bar_only)
        bar = workbook["BarRooster"]
        for col, date in enumerate(expected_dates, start=4):
            with self.subTest(date=date):
                slots = saturday_slots(bar, col)
                self.assertEqual(tuple(slots), SPECIAL)
                self.assertIn(f"Vroege dienst {date}", slots[SPECIAL[0]])
                self.assertIn(f"Dienst A {date}", slots[SPECIAL[1]])
                self.assertIn(f"Dienst B {date}", slots[SPECIAL[2]])
                self.assertIn(f"Dienst C {date}", slots[SPECIAL[3]])
                self.assertIn("Normale notitie", slots[SPECIAL[0]])
                self.assertIn("Notitie A", slots[SPECIAL[1]])
                self.assertIn("Notitie B", slots[SPECIAL[2]])
                self.assertIn("Notitie C", slots[SPECIAL[3]])
                self.assertEqual(slots[SPECIAL[4]], [])  # zichtbaar, ook zonder bezetting
                if date == "2027-01-02":
                    self.assertIn("📅 Hele dag", slots[SPECIAL[0]])
                    self.assertIn("14:00: Wedstrijd B", slots[SPECIAL[2]])
                    self.assertIn("17:00: Activiteit C", slots[SPECIAL[3]])
        # Ook lege toekomstige weken moeten precies dezelfde drie tijdslots hebben.
        for col in range(4, bar.max_column + 1):
            self.assertEqual(tuple(saturday_slots(bar, col)), SPECIAL)
        if not bar_only:
            ck = workbook["CommissieKamer"]
            for col in range(4, ck.max_column + 1):
                self.assertEqual(tuple(saturday_slots(ck, col)), tuple(app.CK_DEFAULT_SLOTS["Zaterdag"]))
            calendar_values = [str(cell.value) for row in workbook["Activiteiten"] for cell in row]
            self.assertTrue(any("Buiten openingstijd" in value for value in calendar_values))

    def test_vanaf_december_korte_weeklabels(self):
        self.check_temporary_export("2026-12-26 12:00", "short", DATES)

    def test_op_2_januari_tot_middernacht(self):
        self.check_temporary_export("2027-01-02 23:59:59", "iso", DATES[1:], bar_only=True)

    def test_vanaf_3_januari_normale_tijden(self):
        workbook = self.make_workbook("2027-01-03 00:00:00", "short", temporary=False)
        bar = workbook["BarRooster"]
        self.assertEqual(bar["D1"].value, "Week 53")
        for col in range(4, bar.max_column + 1):
            slots = saturday_slots(bar, col)
            self.assertEqual(tuple(slots), NORMAL)
        self.assertIn("Normaal-2027-01-09", saturday_slots(bar, 5)[NORMAL[0]])
        self.assertIn("Normale notitie", saturday_slots(bar, 5)[NORMAL[0]])
        self.assertNotIn("Notitie B", [v for vals in saturday_slots(bar, 5).values() for v in vals])

    def test_vroege_diensten_januari_en_februari(self):
        dates = ("2027-01-16", "2027-01-23", "2027-01-30", "2027-02-06", "2027-02-13")
        workbook = self.make_workbook(
            "2026-12-26 12:00", "short", temporary=True, dates=dates, days_ahead=60
        )
        bar = workbook["BarRooster"]
        for date in dates:
            header = "Week " + str(pd.Timestamp(date).isocalendar().week)
            col = next(cell.column for cell in bar[1] if cell.value == header)
            slots = saturday_slots(bar, col)
            self.assertEqual(tuple(slots), SPECIAL)
            self.assertIn(f"Vroege dienst {date}", slots[SPECIAL[0]])
            self.assertEqual(slots[SPECIAL[-1]], [])

    def test_automatisch_extra_slot_voor_geplande_dienst(self):
        source = app.normalize_dataframe([
            duty("2027-01-16", "06:30", "07:30", "Extra vroege dienst")
        ], app.TZ)
        slots, _ = app.merge_custom_slots_into_defaults(
            [source], app.bar_default_slots(temporary=True),
            fixed_activity_days=("Zaterdag",),
        )
        self.assertEqual(slots["Zaterdag"][0], ("06:30", "07:30"))
        self.assertEqual(tuple(slots["Zaterdag"][1:]), SPECIAL)

    def test_normale_tijden_na_uitzonderingsweek(self):
        workbook = self.make_workbook("2027-01-04 12:00", "short", temporary=False, bar_only=True)
        self.assertEqual(workbook.sheetnames, ["BarRooster"])
        bar = workbook["BarRooster"]
        self.assertEqual(bar["D1"].value, "Week 1")
        self.assertEqual(tuple(saturday_slots(bar, 4)), NORMAL)


if __name__ == "__main__":
    unittest.main()

