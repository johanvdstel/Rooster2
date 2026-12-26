"""Controleer dat een wijziging van app.py een hoger versienummer krijgt."""
import ast
import re
import subprocess
import sys
from pathlib import Path


def version(source):
    for node in ast.parse(source).body:
        if isinstance(node, ast.Assign) and any(
                isinstance(target, ast.Name) and target.id == "__version__"
                for target in node.targets):
            value = ast.literal_eval(node.value)
            if isinstance(value, str) and re.fullmatch(r"[0-9]+(?:\.[0-9]+){3}", value):
                return value, tuple(map(int, value.split(".")))
    raise ValueError("app.py moet een vierdelig versienummer bevatten, bijvoorbeeld 3.6.8.4")


def check_version(base, current):
    if base == current:
        return "app.py ongewijzigd; geen versie-update vereist."
    old, old_parts = version(base)
    new, new_parts = version(current)
    if new_parts <= old_parts:
        raise ValueError(f"Verhoog __version__ in app.py (was {old}, is {new}).")
    return f"Versie verhoogd van {old} naar {new}."


def main():
    before = subprocess.check_output(["git", "show", f"{sys.argv[1]}:app.py"], text=True)
    after = Path("app.py").read_text(encoding="utf-8")
    print(check_version(before, after))


if __name__ == "__main__":
    try:
        main()
    except ValueError as error:
        sys.exit(str(error))
