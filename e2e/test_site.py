"""The public page. Needs Chrome, but no server."""

import functools
import http.server
import json
import threading

import pytest

from conftest import ROOT, one, text


@pytest.fixture(scope="module")
def site():
    class H(http.server.SimpleHTTPRequestHandler):
        def log_message(self, *a):
            pass

    s = http.server.ThreadingHTTPServer(("127.0.0.1", 0), functools.partial(H, directory=ROOT / "site"))
    threading.Thread(target=s.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{s.server_port}/"
    s.shutdown()


def test_numbers_on_the_page_are_the_measured_ones(chrome, site):
    chrome.get(site)
    runs = json.loads((ROOT / "site/results.json").read_text())["runs"]
    for setting in ("quick work", "slow work"):
        mine = [r for r in runs if r["setting"] == setting]
        body = f'tbody[data-setting="{setting}"] '
        head = text(chrome, body + ".group")
        assert f"{sum(r['counts'][0]['sent'] for r in mine):,} alerts, {sum(r['crashes'] for r in mine)} crashes" in head
        for i, c in enumerate(mine[0]["counts"]):
            cells = [e.text for e in chrome.find_elements("css selector", f'{body}[data-way="{c["way"]}"] td')]
            assert cells == [str(sum(r["counts"][i][k] for r in mine)) for k in ("lost", "repeated")]
            assert all(r["counts"][3]["repeated_after_dropping_ids"] == 0 for r in mine)
        # The bars must have the lengths of the numbers.
        bars = chrome.execute_script("return [...document.querySelectorAll(arguments[0] + 'td b')].map(b => [b.getBoundingClientRect().width / 1, +b.parentNode.textContent])", body)
        for w, n in bars:
            if n > 5:
                full = chrome.execute_script("return document.querySelector('[data-way=fixed-name] td:nth-child(3) b').getBoundingClientRect().width")
                assert abs(w / full - n / 330) < 0.01, (w, n)


def test_toy(chrome, site):
    chrome.get(site)
    chrome.get_log("browser")  # other tests share this browser
    chrome.get(site)
    lane = lambda w: text(chrome, f"#lane-{w} output")
    chrome.execute_script("toy.stop(); toy.step(5200)")
    plug = one(chrome, "#plug")
    chrome.execute_script("arguments[0].click()", plug)
    assert plug.text == "Plug it in" and "dark" in one(chrome, "body").get_attribute("class")
    assert "dead" in text(chrome, "#now")
    chrome.execute_script("toy.stop(); toy.step(3000); arguments[0].click(); toy.stop(); toy.step(3000)", plug)
    assert not lane("quick-start").startswith("0 lost")
    assert lane("fixed-name").startswith("0 lost") and not lane("fixed-name").endswith(" 0 twice")
    assert lane("commit-after").startswith("0 lost") and lane("burst-relay").startswith("0 lost")
    assert not chrome.get_log("browser")


def test_phone(chrome, site):
    try:
        for w in (320, 390, 768):
            chrome.execute_cdp_cmd("Emulation.setDeviceMetricsOverride", {"width": w, "height": 800, "deviceScaleFactor": 1, "mobile": True})
            chrome.get(site)
            chrome.execute_script("toy.stop(); toy.step(9000)")
            assert chrome.execute_script("return document.documentElement.scrollWidth <= innerWidth"), w
            seen = chrome.execute_script("return [...document.querySelectorAll('#lane-burst-relay i')].filter(e => e.offsetWidth > 8 && e.className === 'once').length")
            assert seen >= 11, (w, seen)
            assert chrome.execute_script("const b = document.querySelector('#plug'); return b.scrollWidth <= b.clientWidth"), w
    finally:
        chrome.execute_cdp_cmd("Emulation.clearDeviceMetricsOverride", {})
