"""Two people use the whole setup, each in a browser of their own.

It needs the setup from deploy/practice.yaml with accounts switched on. CI shows how (job "server"):
  SITE_URL         where the page is
  SITE_CA          file with the certificate burstctl should believe
  RECEIVER_HOST    the name under which the relay finds this computer
  ACCOUNTS_STOP    command that stops accounts
  ACCOUNTS_START   command that starts it again
  RESTORE          command that makes a backup and goes back to it
  BLOCK            command that runs block.sh, which a test may add an account to"""

import json
import os
import subprocess

import pytest
from conftest import Receiver, browser, every, one, text, until
from test_page import button, click, fill, no_errors

SITE = os.environ.get("SITE_URL")
if not SITE:
    pytest.skip("SITE_URL is not set", allow_module_level=True)


@pytest.fixture
def two():
    both = [browser("--ignore-certificate-errors") for _ in range(2)]
    yield both
    for d in both:
        d.quit()


@pytest.fixture
def receiver():
    r = Receiver("0.0.0.0" if "RECEIVER_HOST" in os.environ else "127.0.0.1", os.environ.get("RECEIVER_HOST", "127.0.0.1"))
    yield r
    r.shutdown()
    r.server_close()


def ask_github(d):
    d.get(SITE)
    d.wait.until(lambda d: one(d, "#github").is_displayed())
    click(d, one(d, "#github"))
    d.wait.until(lambda d: every(d, "#yes"))


def sign_in(d, name):
    ask_github(d)
    one(d, "[name=login]").send_keys(name)
    click(d, one(d, "#yes"))
    d.wait.until(lambda d: text(d, "#who") == f"Signed in as {name}.")
    d.wait.until(lambda d: d.execute_script("const y = document.getElementById('who').getBoundingClientRect().top; return y > 0 && y < innerHeight"))


def add(d, name, url):
    click(d, button(d, "Add a receiver"))
    fill(d, "name", name)
    fill(d, "url", url)
    click(d, button(d, "Save"))
    d.wait.until(lambda d: text(d, ".secret code").startswith("whsec_"))
    click(d, button(d, "I have it"))


def burstctl(programs, key, *args):
    env = {k: v for k, v in os.environ.items() if not k.startswith("BURST_")} | {"BURST_KEY": key, "BURST_URL": SITE, "SSL_CERT_FILE": os.environ.get("SITE_CA", "")}
    return subprocess.run([programs / "burstctl", *args], env=env, capture_output=True, text=True, timeout=30)


def delete_account(d, name):
    fill(d, "user_name", name, "#delete-form")
    click(d, button(d, "Delete my account"))
    d.wait.until(lambda d: "deleted" in text(d, "#sign-in-say"))


def test_from_signing_in_to_deleting_the_account(two, receiver, programs):
    ann, ben = two
    sign_in(ann, "ann")
    assert ann.current_url.startswith(SITE)
    assert not one(ann, "#token-form").is_displayed()
    add(ann, "dome", receiver.url)
    ann.wait.until(lambda d: "Waiting for the check" in text(d, ".sub .state"))
    assert not receiver.calls

    receiver.agrees = False
    click(ann, button(ann, "Check it", ".sub"))
    ann.wait.until(lambda d: "It did not work" in text(d, ".sub .note"))
    receiver.agrees = True
    click(ann, button(ann, "Check it", ".sub"))
    ann.wait.until(lambda d: button(d, "Send a test", ".sub").is_displayed())
    until(receiver.alerts, 60)

    sign_in(ben, "ben")
    ben.wait.until(lambda d: "no receivers yet" in text(d, "#subs"))
    assert "dome" not in one(ben, "body").text

    fill(ann, "key_name", "laptop", "#key-form")
    click(ann, button(ann, "Make a key"))
    ann.wait.until(lambda d: text(d, ".secret code").startswith("brk_"))
    key = text(ann, ".secret code")
    click(ann, button(ann, "I have it"))
    ann.wait.until(lambda d: "laptop" in text(d, "#keys"))  # the list comes a moment after the key
    assert key not in one(ann, "body").text
    got = burstctl(programs, key, "sub", "list")
    assert [s["name"] for s in json.loads(got.stdout)["subscriptions"]] == ["dome"], got.stderr

    # A pass is not left behind where the next person at this computer finds it.
    assert ann.execute_script("return sessionStorage.length + localStorage.length") == 0
    assert "eyJ" not in ann.execute_script("return document.cookie")
    ann.refresh()
    ann.wait.until(lambda d: text(d, ".sub h3") == "dome")

    fill(ann, "user_name", "ben", "#delete-form")
    click(ann, button(ann, "Delete my account"))
    ann.wait.until(lambda d: "not your user name" in text(d, "#mine-wrong"))
    delete_account(ann, "ann")
    assert not every(ann, ".sub") and not one(ann, "#manage").is_displayed()
    assert "401" in burstctl(programs, key, "sub", "list").stderr
    before, seen = len(receiver.alerts()), stored(ann)
    until(lambda: stored(ann) > seen + 3, 60)
    assert len(receiver.alerts()) <= before + 1, "only one that was already on its way may still come"

    sign_in(ann, "ann")
    ann.wait.until(lambda d: "no receivers yet" in text(d, "#subs"))
    delete_account(ann, "ann")
    delete_account(ben, "ben")
    no_errors(ann, "401", "favicon")  # the 401: asking who is signed in, when nobody is


def stored(d):
    return d.execute_script("const r = new XMLHttpRequest(); r.open('GET', '/v1/status', false); r.send(); return JSON.parse(r.responseText).notices")


def test_saying_no_and_signing_out(two):
    d, _ = two
    ask_github(d)
    click(d, one(d, "#no"))
    d.wait.until(lambda d: "did not work" in text(d, "#sign-in-say"))
    assert "signin" not in d.current_url
    sign_in(d, "cem")
    click(d, button(d, "Sign out"))
    d.wait.until(lambda d: one(d, "#github").is_displayed())
    d.refresh()
    d.wait.until(lambda d: one(d, "#github").is_displayed())
    assert not one(d, "#manage").is_displayed()
    sign_in(d, "cem")
    delete_account(d, "cem")


def test_alerts_go_out_while_accounts_is_stopped(two, receiver):
    dan, visitor = two
    sign_in(dan, "dan")
    add(dan, "dome", receiver.url)
    dan.wait.until(lambda d: button(d, "Check it", ".sub"))
    click(dan, button(dan, "Check it", ".sub"))
    until(receiver.alerts, 60)
    subprocess.run(os.environ["ACCOUNTS_STOP"], shell=True, check=True)
    try:
        before = len(receiver.alerts())
        until(lambda: len(receiver.alerts()) > before + 2, 60)
        click(dan, button(dan, "Pause", ".sub"))  # the pass from before still works
        dan.wait.until(lambda d: "paused by hand" in text(d, ".sub .state"))
        visitor.get(SITE)
        visitor.wait.until(lambda d: text(d, "#sign-in-say") == "Signing in does not work right now. Alerts still go out.")
        assert not one(visitor, "#github").is_displayed()
    finally:
        subprocess.run(os.environ["ACCOUNTS_START"], shell=True, check=True)
    until(lambda: one(visitor, "#github").is_displayed(), 90)  # by itself
    sign_in(dan, "dan")
    dan.wait.until(lambda d: text(d, ".sub h3") == "dome")
    delete_account(dan, "dan")


def test_a_backup_brings_receivers_and_accounts_back(two, receiver):
    eve, _ = two
    sign_in(eve, "eve")
    add(eve, "dome", receiver.url)
    eve.wait.until(lambda d: button(d, "Check it", ".sub"))
    click(eve, button(eve, "Check it", ".sub"))
    until(receiver.alerts, 60)
    subprocess.run(os.environ["RESTORE"], shell=True, check=True)
    # While programs start again a request can also be cut off. That means "not yet".
    until(lambda: eve.execute_script("return fetch('/account/version').then(r => r.ok, () => false)"), 90)
    before = len(receiver.alerts())
    until(lambda: len(receiver.alerts()) > before, 60)
    sign_in(eve, "eve")
    eve.wait.until(lambda d: text(d, ".sub h3") == "dome")
    delete_account(eve, "eve")


def test_whoever_is_blocked_stays_out(two, receiver):
    gus, _ = two
    name = "gus-" + os.urandom(3).hex()  # blocked for good, so each run needs somebody new
    sign_in(gus, name)
    add(gus, "dome", receiver.url)
    click(gus, button(gus, "Check it", ".sub"))
    until(receiver.alerts, 60)
    people = subprocess.run(os.environ["BLOCK"], shell=True, check=True, capture_output=True, text=True).stdout
    [line] = [p for p in people.splitlines() if f" {name} " in p]
    assert receiver.url in line
    subprocess.run(f"{os.environ['BLOCK']} {line.split()[0]}", shell=True, check=True)
    before, seen = len(receiver.alerts()), stored(gus)
    until(lambda: stored(gus) > seen + 3, 60)
    assert len(receiver.alerts()) <= before + 1, "only one that was already on its way may still come"
    ask_github(gus)
    one(gus, "[name=login]").send_keys(name)
    click(gus, one(gus, "#yes"))
    gus.wait.until(lambda d: "did not work" in text(d, "#sign-in-say"))
    assert one(gus, "#github").is_displayed() and not one(gus, "#manage").is_displayed()


def test_phone_has_no_sideways_scroll(two, receiver):
    d, _ = two
    for w in (320, 390):
        d.execute_cdp_cmd("Emulation.setDeviceMetricsOverride", {"width": w, "height": 800, "deviceScaleFactor": 1, "mobile": True})
        fits = lambda: d.execute_script("return document.documentElement.scrollWidth <= innerWidth")
        d.get(SITE)
        d.wait.until(lambda d: one(d, "#github").is_displayed())
        assert fits(), w
        sign_in(d, "a-rather-long-user-name-of-thirty-nine-ch")
        add(d, "a receiver with a long name, which has to wrap somewhere", receiver.url + "/with/a/long/address" * 5)
        fill(d, "key_name", "the computer in the dome, on the left", "#key-form")
        click(d, button(d, "Make a key"))
        d.wait.until(lambda d: every(d, ".secret code"))
        assert fits(), w
        delete_account(d, "a-rather-long-user-name-of-thirty-nine-ch")
