package io.github.abhinav343.accounts;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class LimitsTest extends ServerTest {
    @Test
    void countsEachAddressByItself() {
        var now = new AtomicReference<>(Instant.parse("2027-01-10T16:00:00Z"));
        var l = new Limits(20, now::get);
        for (var i = 0; i < 20; i++) {
            assertThat(l.waitFor("203.0.113.1")).isZero();
        }
        assertThat(l.waitFor("203.0.113.1")).isEqualTo(Duration.ofSeconds(3));
        assertThat(l.waitFor("203.0.113.2")).isZero();
        now.set(now.get().plusSeconds(3));
        assertThat(l.waitFor("203.0.113.1")).isZero();
        assertThat(l.waitFor("203.0.113.1")).isPositive();

        for (var i = 0; i < 20; i++) { // one home has all of these
            l.waitFor("2001:db8:1:2::" + i);
        }
        assertThat(l.waitFor("2001:db8:1:2:ffff::1")).isPositive();
        assertThat(l.waitFor("2001:db8:1:3::1")).isZero();
        for (var i = 0; i < 100; i++) { // the server itself and its own network
            assertThat(l.waitFor("172.18.0.1")).isZero();
            assertThat(l.waitFor("127.0.0.1")).isZero();
        }
        now.set(now.get().plusSeconds(120));
        l.waitFor("203.0.113.9");
        assertThat(l.size()).isEqualTo(1);
    }

    @Test
    void guessingKeysIsSlow() {
        var b = browser();
        var refused = 0;
        for (var i = 0; i < 30; i++) {
            var r = b.send("POST", "/account/keys/token", null, "Authorization", "Bearer brk_" + i);
            if (r.statusCode() == 429) {
                refused++;
                assertThat(r.headers().firstValue("Retry-After").orElseThrow()).matches("[1-9]\\d?");
            }
        }
        assertThat(refused).isBetween(8, 10);
        assertThat(b.get("/oauth2/authorization/github").statusCode()).isEqualTo(429); // the same count
        for (var path : new String[] {"/%6fauth2/authorization/github", "//oauth2/authorization/github", "/oauth2;x/authorization/github"}) { // written in another way
            assertThat(b.get(path).statusCode()).as(path).isIn(400, 429);
        }
        assertThat(b.get("/account/version").statusCode()).isEqualTo(200);
        assertThat(browser().get("/oauth2/authorization/github").statusCode()).isEqualTo(302);
    }
}
