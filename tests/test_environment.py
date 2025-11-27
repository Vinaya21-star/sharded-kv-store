from importlib.metadata import version
from pathlib import Path

ROOT = Path(__file__).parent.parent


def test_installed_packages_match_the_pins():
    pins = [
        line.strip().split("==")
        for name in ("requirements.txt", "requirements-dev.txt")
        for line in (ROOT / name).read_text().splitlines()
        if "==" in line
    ]
    assert pins
    assert {name: version(name) for name, _ in pins} == dict(pins)
