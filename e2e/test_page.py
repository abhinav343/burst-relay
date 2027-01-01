from conftest import TOKEN, every, one, text, until


def button(d, text, inside="#send"):
    return next(b for b in every(d, inside + " button") if b.text == text)


def click(d, e):
    # New alerts keep pushing the page down, so a click by position can miss.
    assert e.is_displayed() and e.is_enabled()
    d.execute_script("arguments[0].click()", e)


def fill(d, name, value, form="#sub-form"):
    e = one(d, f"{form} [name={name}]")
    e.clear()
    e.send_keys(value)


def unlock(d):
    fill(d, "token", TOKEN, "#token-form")
    click(d, button(d, "Open"))
    d.wait.until(lambda d: button(d, "Add a receiver").is_displayed())


def no_errors(d, *allowed):
    bad = [l["message"] for l in d.get_log("browser") if not any(a in l["message"] for a in allowed)]
    assert not bad, bad


def test_shows_the_line_and_says_the_alerts_are_made_up(page):
    page.wait.until(lambda d: text(d, "#word") == "LIVE")
    assert one(page, "#practice").is_displayed()
    assert "made up" in text(page, "#practice")
    assert "0 s ago" in text(page, "#facts") or "1 s ago" in text(page, "#facts") or "2 s ago" in text(page, "#facts")
    no_errors(page)


def test_new_alerts_appear_by_themselves_newest_first(page):
    top = lambda d: int(one(d, "tr.row").get_attribute("data-seq"))
    before = top(page)
    page.wait.until(lambda d: top(d) > before)
    seqs = page.execute_script("return [...document.querySelectorAll('tr.row')].map(r => +r.dataset.seq)")
    assert seqs == sorted(set(seqs), reverse=True)
    no_errors(page)


def test_one_alert_opens_with_its_whole_event_and_the_original(page):
    fill(page, "q", "Fermi", "#find")
    # The search redraws the list, so look and click in one go.
    seq = page.wait.until(lambda d: d.execute_script("""
        const rows = [...document.querySelectorAll('tr.row')];
        if (!rows.length || rows.some(r => !/Fermi/.test(r.textContent))) return null;
        const r = rows.find(r => r.querySelector('.type.update'));
        r?.querySelector('button').click();
        return r?.dataset.seq"""))
    page.wait.until(lambda d: len(every(d, ".story li")) >= 2)
    assert "initial" in every(page, ".story li")[0].text
    assert page.find_element("css selector", f"tr.row[data-seq='{seq}'] button").get_attribute("aria-expanded") == "true"
    assert one(page, ".more dd a[href^='https://gcn.nasa.gov/']").get_attribute("href") == "https://gcn.nasa.gov/notices"
    click(page, one(page, ".raw"))
    page.wait.until(lambda d: "<voe:VOEvent" in text(d, ".more pre"))
    no_errors(page)


def test_an_original_that_was_not_kept_is_explained(page, system):
    seq = page.wait.until(lambda d: d.execute_script("const r = document.querySelector('tr.row'); r.querySelector('button').click(); return r.dataset.seq"))
    system.sql(f"UPDATE notices SET raw = '' WHERE seq = {seq}")  # what the clean-up does
    click(page, page.wait.until(lambda d: one(d, ".raw")))
    page.wait.until(lambda d: "only kept for 7 days." in text(d, ".more"))
    assert not every(page, ".raw")
    no_errors(page, "410")


def test_search_and_kind(page):
    page.execute_script("const s=document.querySelector('[name=kind]'); s.value='neutrino'; s.dispatchEvent(new Event('input',{bubbles:true}))")
    page.wait.until(lambda d: every(d, "tr.row") and all("IceCube" in r.text for r in every(d, "tr.row")))
    fill(page, "q", "no such thing", "#find")
    page.wait.until(lambda d: "No stored alert matches" in text(d, "#none"))
    no_errors(page)


def test_map_mark_opens_the_alert(page):
    page.wait.until(lambda d: every(d, "#events .ev"))
    label = page.execute_script("const e=[...document.querySelectorAll('#events .ev')].at(-1); const l=e.getAttribute('aria-label'); e.focus(); e.dispatchEvent(new KeyboardEvent('keydown',{key:'Enter',bubbles:true})); return l")
    page.wait.until(lambda d: every(d, "tr.more"))
    assert one(page, "tr.row:has(+ tr.more) button").text == label.removesuffix(", taken back")
    no_errors(page)


def test_wrong_token(page):
    fill(page, "token", "not-the-token", "#token-form")
    click(page, button(page, "Open"))
    page.wait.until(lambda d: "not right" in text(d, "#token-wrong") or "wrong" in text(d, "#token-wrong"))
    assert not one(page, "#manage").is_displayed()
    no_errors(page, "401")


def test_receiver_from_start_to_end(page, receiver):
    unlock(page)
    click(page, button(page, "Add a receiver"))
    fill(page, "name", "dome")
    fill(page, "url", receiver.url)
    click(page, one(page, "#f-kinds [value=burst]"))
    fill(page, "max_error_deg", "lots")
    click(page, button(page, "Save"))
    page.wait.until(lambda d: "must be a number" in text(d, "#sub-wrong"))
    fill(page, "max_error_deg", "12")
    fill(page, "near_ra", "10")
    click(page, button(page, "Save"))
    page.wait.until(lambda d: "too, or empty" in text(d, "#sub-wrong"))
    one(page, "[name=near_ra]").clear()
    click(page, button(page, "Try it on the last 200 alerts"))
    page.wait.until(lambda d: "would have been sent" in text(d, "#tried"))
    assert "kind" in text(page, "#tried") or "error" in text(page, "#tried")
    click(page, button(page, "Save"))
    page.wait.until(lambda d: text(d, ".secret code").startswith("whsec_"))
    assert "burst; error within 12°" in text(page, ".sub")
    until(lambda: len(receiver.calls) >= 3)
    assert all("webhook-signature" in {k.lower() for k in h} for h, _ in receiver.calls)
    first = receiver.calls[0][1]["notice"]
    assert first["kind"] == "burst" and first["error_deg"] <= 12

    click(page, button(page, "Send a test", ".sub"))
    page.wait.until(lambda d: "It answered 200" in text(d, ".sub .note"))
    click(page, button(page, "History", ".sub"))
    page.wait.until(lambda d: every(d, ".sub tbody tr"))
    assert "sent" in text(page, ".sub tbody")
    page.wait.until(lambda d: not text(d, ".sub .counts").startswith("0 sent"))  # by itself

    click(page, button(page, "Change", ".sub"))
    assert one(page, "[name=max_error_deg]").get_attribute("value") == "12"
    assert one(page, "#f-kinds [value=burst]").is_selected()
    fill(page, "name", "big dome")
    click(page, button(page, "Save"))
    page.wait.until(lambda d: text(d, ".sub h3") == "big dome")

    click(page, button(page, "Pause", ".sub"))
    page.wait.until(lambda d: button(d, "Resume", ".sub"))
    click(page, button(page, "Delete", ".sub"))
    assert every(page, ".sub"), "one click must not delete"
    click(page, button(page, "Really delete?", ".sub"))
    page.wait.until(lambda d: "No receivers yet" in text(d, "#subs"))
    no_errors(page)


def test_receiver_that_fails_is_shown(page, receiver):
    receiver.answer = 503
    unlock(page)
    click(page, button(page, "Add a receiver"))
    fill(page, "name", "broken")
    fill(page, "url", receiver.url)
    click(page, button(page, "Save"))
    until(lambda: receiver.calls)

    def failing(d):
        d.refresh()
        d.wait.until(lambda d: every(d, ".sub"))
        return "Failing since" in text(d, ".sub")

    page.wait.until(failing)  # and the tab still knows the token
    click(page, button(page, "Delete", ".sub"))
    click(page, button(page, "Really delete?", ".sub"))
    page.wait.until(lambda d: "No receivers yet" in text(d, "#subs"))
    no_errors(page)


def test_phone_has_no_sideways_scroll(page):
    try:
        for w in (320, 390, 768):
            page.execute_cdp_cmd("Emulation.setDeviceMetricsOverride", {"width": w, "height": 800, "deviceScaleFactor": 1, "mobile": True})
            assert page.execute_script("return document.documentElement.scrollWidth <= innerWidth"), w
        small = page.execute_script("return [...document.querySelectorAll('nav a, select, input:not([type=checkbox])')].filter(e => e.offsetParent && e.getBoundingClientRect().height < 24).length")
        assert small == 0
    finally:
        page.execute_cdp_cmd("Emulation.clearDeviceMetricsOverride", {})
