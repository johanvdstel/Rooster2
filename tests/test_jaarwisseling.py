"""Regressietest voor de Excel-roosters rond de ISO-jaarwisseling.

Alle brongegevens zijn fictief; er wordt geen Sportlink of Dropbox benaderd.
"""
import unittest
from unittest.mock import patch
from urllib.parse import urlparse

import pandas as pd
from openpyxl import load_workbook

# app.py bevat ook de Streamlit-interface. Een gewone import start geen
# server; de netwerkbeveiliging geldt ook tijdens het importeren.
with patch("requests.sessions.Session.request", side_effect=AssertionError("Geen netwerk in tests")):
    import app


# 2 januari 2027 valt nog in ISO-week 53 van 2026.
SATURDAYS = (
    ("2026-12-26", "2026-W52", "Week 52", "26-Dec", "26 dec"),
    ("2027-01-02", "2026-W53", "Week 53", "02-Jan", "02 jan"),
    ("2027-01-09", "2027-W01", "Week 1", "09-Jan", "09 jan"),
)


def duty(date, name):
    return {
        "naam": name,
        "datumvanaf": f"{date}T07:30:00+01:00",
        "datumtot": f"{date}T10:00:00+01:00",
        "tijdvanaf": "07:30",
        "tijdtot": "10:00",
    }


def program(date, tag):
    return {
        "wedstrijddatum": f"{date}T08:15:00+01:00",
        "thuisteam": f"Testteam-{tag}",
        "thuisteamclubrelatiecode": app.CKC_CLUBRELATIECODE,
        "uitteam": "Fictieve tegenstander",
        "uitteamclubrelatiecode": "TEST",
        "accommodatie": app.CKC_ACCOMMODATIE,
    }


def activity(date, tag):
    return {
        "datumvan": f"{date}T09:00:00+01:00",
        "activiteit": f"Testactiviteit-{tag}",
        "heledag": False,
    }


class JaarwisselingTests(unittest.TestCase):
    def setUp(self):
        # Elke onverwachte echte HTTP-aanvraag laat de test onmiddellijk falen.
        no_network = patch("requests.sessions.Session.request",
                           side_effect=AssertionError("Geen netwerk in tests"))
        no_network.start()
        self.addCleanup(no_network.stop)

    def check_export(self, today, week_label, expected):
        clock = pd.Timestamp(today)
        tags = [(date, iso) for date, iso, *_ in SATURDAYS]
        matches = [program(date, tag) for date, tag in tags]
        activities = [activity(date, tag) for date, tag in tags]
        overrides = {
            (date, "07:30", location): [f"Override-{location}-{tag}"]
            for date, tag in tags for location in ("bar", "ck")
        }
        manual = "\n".join(
            f"{date} 07:30 {location} Testnotitie-{location}-{tag}"
            for date, tag in tags for location in ("bar", "ck")
        )

        def fixture_http(url, debug=False, stats=None):
            path = urlparse(url).path
            if path == "/programma":
                return matches, []
            if path == "/verenigingsactiviteiten":
                return activities, []
            self.fail(f"Onverwachte Sportlink-bron: {path}")

        def duties(location):
            source = [
                record
                for date, tag in tags
                for record in (duty(date, f"Testdienst-{location}-{tag}"),
                               duty(date, "Afgeschermd"))
            ]
            return app.filter_from_current_week(app.normalize_dataframe(source, app.TZ), app.TZ)

        with patch.object(app, "now_naive_in_tz", return_value=clock), \
             patch.object(app, "now_aware_in_tz", return_value=clock.tz_localize(app.TZ)), \
             patch.object(app, "WEEK_LABEL", week_label), \
             patch.object(app, "temporary_bar_saturday_active", return_value=False), \
             patch.object(app, "http_get_json", side_effect=fixture_http), \
             patch.object(app, "load_afgeschermd_overrides_from_dropbox",
                          return_value=(overrides, [], None, [])):
            annotations = app.parse_manual_text(manual)
            result = app.make_excel(duties("bar"), duties("ck"), annotations, days_ahead=22)

        xlsx, slot_warnings, placement_warnings, override_warnings, override_error, *_ = result
        self.assertEqual(slot_warnings, [])
        self.assertEqual(placement_warnings, [])
        self.assertEqual(override_warnings, [])
        self.assertIsNone(override_error)
        workbook = load_workbook(xlsx)
        self.addCleanup(workbook.close)
        self.assertEqual(workbook.sheetnames, ["BarRooster", "CommissieKamer", "Activiteiten"])

        for sheet_name, location in (("BarRooster", "bar"), ("CommissieKamer", "ck")):
            sheet = workbook[sheet_name]
            headers = {cell.value: cell.column for cell in sheet[1][3:]}
            self.assertEqual(list(headers)[:len(expected)],
                             [row[2 if week_label == "short" else 1] for row in expected])
            for date, iso, short, roster_date, _ in expected:
                with self.subTest(sheet=sheet_name, date=date, labels=week_label):
                    col = headers[short if week_label == "short" else iso]
                    rows = [
                        cell.row for cell in list(sheet.columns)[col - 1]
                        if str(cell.value).lower() == f"Zaterdag ({roster_date})".lower()
                    ]
                    self.assertEqual(len(rows), 1)
                    header = rows[0]
                    self.assertEqual(sheet.cell(header + 1, 2).value, "07:30")
                    self.assertEqual(sheet.cell(header + 1, 3).value, "10:00")
                    self.assertEqual(sheet.cell(header + 1, col).value, f"Testnotitie-{location}-{iso}")
                    self.assertEqual(sheet.cell(header + 2, col).value, f"08:15: Testteam-{iso}")
                    self.assertEqual(sheet.cell(header + 3, col).value, f"09:00: Testactiviteit-{iso}")
                    self.assertEqual(
                        set(sheet.cell(header + 4, col).value.splitlines()),
                        {f"Testdienst-{location}-{iso}", f"Override-{location}-{iso}"},
                    )

            # Geen dubbele of verkeerd geplaatste fictieve gegevens in andere weken.
            for date, iso, short, *_ in SATURDAYS:
                correct_col = headers.get(short if week_label == "short" else iso)
                for col in range(4, sheet.max_column + 1):
                    occurrences = sum(
                        str(cell.value).count(iso)
                        for cell in list(sheet.columns)[col - 1][1:]
                    )
                    self.assertEqual(occurrences, 5 if col == correct_col and date in
                                     {row[0] for row in expected} else 0)

        calendar = workbook["Activiteiten"]
        for date, iso, _, _, calendar_date in expected:
            with self.subTest(sheet="Activiteiten", date=date):
                rows = [cell.row for cell in list(calendar.columns)[0] if cell.value == iso]
                self.assertEqual(len(rows), 1)
                row = rows[0]
                self.assertEqual(calendar.cell(row, 7).value.lower(), calendar_date)
                self.assertEqual(calendar.cell(row + 1, 7).value, f"09:00 Testactiviteit-{iso}")
        self.assertEqual(
            [cell.value for cell in list(calendar.columns)[0][1:] if cell.value],
            [row[1] for row in expected],
        )

    def test_korte_weeklabels(self):
        self.check_export("2026-12-26 12:00", "short", SATURDAYS)

    def test_iso_weeklabels(self):
        self.check_export("2026-12-26 12:00", "iso", SATURDAYS)

    def test_op_nieuwjaarsdag(self):
        # Week 52 vervalt; week 53 blijft geldig ondanks kalenderjaar 2027.
        self.check_export("2027-01-01 12:00", "short", SATURDAYS[1:])


if __name__ == "__main__":
    unittest.main()

