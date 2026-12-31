import re

from conftest import one, text, until


def test_turns_orange_when_the_heartbeat_stops_and_green_again(page, system):
    page.wait.until(lambda d: text(d, "#word") == "LIVE")
    green = page.execute_script("return getComputedStyle(document.body).backgroundColor")
    system.sim.kill()
    system.sim.wait()
    until(lambda: text(page, "#word") == "SILENT", 60)
    assert "may be missing" in text(page, "#say")
    assert page.execute_script("return getComputedStyle(document.body).backgroundColor") != green
    system.sim = system.new_sim()
    until(lambda: text(page, "#word") == "LIVE", 60)
    page.get_log("browser")


def test_lost_relay_then_back_with_nothing_missing(page, system):
    system.stop()
    page.wait.until(lambda d: text(d, "#word") == "LOST")
    system.start()
    until(lambda: text(page, "#word") == "LIVE", 40)
    top = system.get("/v1/status")["notices"]
    page.wait.until(lambda d: int(one(d, "tr.row").get_attribute("data-seq")) >= top)
    seqs = page.execute_script("return [...document.querySelectorAll('tr.row')].map(r => +r.dataset.seq)")
    assert len(seqs) == len(set(seqs)) and re.match(r"\d", one(page, "tr.row").text)
