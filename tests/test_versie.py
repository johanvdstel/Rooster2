"""Borg het versienummer in de gebruikersinterface en de versiecontrole."""
import unittest
from pathlib import Path
from unittest.mock import patch

from streamlit.testing.v1 import AppTest

from scripts.check_version import check_version, version


class VersieTests(unittest.TestCase):
    def test_scherm_toont_actuele_versie(self):
        with patch("requests.sessions.Session.request", side_effect=AssertionError("Geen netwerk in tests")):
            at = AppTest.from_file(str(Path("app.py").resolve())).run()
        self.assertFalse(at.exception)
        expected = version(Path("app.py").read_text(encoding="utf-8"))[0]
        self.assertTrue(any(f"versie {expected}" in item.value for item in at.markdown))

    def test_verhoogde_versie_verplicht_bij_codewijziging(self):
        base = '__version__ = "3.6.8.3"\n'
        self.assertIn("ongewijzigd", check_version(base, base))
        self.assertIn("3.6.8.4", check_version(base, '__version__ = "3.6.8.4"\n'))
        for new in ('__version__ = "3.6.8.3"\n# wijziging\n', '__version__ = "3.6.8.2"\n'):
            with self.subTest(new=new), self.assertRaises(ValueError):
                check_version(base, new)
        self.assertIn("3.6.8.10", check_version('__version__ = "3.6.8.9"', '__version__ = "3.6.8.10"'))


if __name__ == "__main__":
    unittest.main()
