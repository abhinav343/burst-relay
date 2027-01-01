package io.github.abhinav343.accounts;

import static org.assertj.core.api.Assertions.assertThat;

import com.jayway.jsonpath.JsonPath;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.tomcat.TomcatWebServer;
import org.springframework.boot.web.server.servlet.context.ServletWebServerApplicationContext;
import org.springframework.security.oauth2.client.web.OAuth2AuthorizedClientRepository;

class SignInTest extends ServerTest {
    @Autowired
    OAuth2AuthorizedClientRepository tokens;

    @Autowired
    ServletWebServerApplicationContext context;

    @AfterEach
    void mend() {
        GITHUB.broken = false;
    }

    @Test
    void asksGitHubForAsLittleAsPossible() {
        for (var host : List.of("burst.example", "evil.example")) {
            var to = browser().askGitHub("Host", host);
            var asked = FakeGitHub.query(to.getRawQuery());
            assertThat(to.toString()).startsWith("https://github.com/login/oauth/authorize?");
            assertThat(asked).doesNotContainKey("scope").containsEntry("code_challenge_method", "S256").containsEntry("client_id", FakeGitHub.CLIENT)
                    .containsEntry("redirect_uri", "https://burst.example/login/oauth2/code/github");
            assertThat(asked.get("state")).hasSizeGreaterThan(20);
        }
    }

    @Test
    void firstTimeMakesAnAccountAndLaterTimesFindIt() {
        var me = browser().signIn(GITHUB, 101, "ann").get("/account/me");
        assertThat(me.statusCode()).isEqualTo(200);
        assertThat(JsonPath.<String>read(me.body(), "$.name")).isEqualTo("ann");
        assertThat(JsonPath.<String>read(me.body(), "$.created_at")).startsWith("20");
        assertThat(JsonPath.<List<?>>read(me.body(), "$.keys")).isEmpty();
        assertThat(me.body()).doesNotContain("Real Name", "real@example.com");

        var renamed = browser().signIn(GITHUB, 101, "ann-at-work").get("/account/me");
        assertThat(JsonPath.<String>read(renamed.body(), "$.name")).isEqualTo("ann-at-work");
        assertThat(JsonPath.<String>read(renamed.body(), "$.created_at")).isEqualTo(JsonPath.<String>read(me.body(), "$.created_at"));
        assertThat(accountsOf(101)).isEqualTo(1);
    }

    @Test
    void twoFirstTimesAtOnceMakeOneAccount() throws Exception {
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            Callable<Browser> one = () -> browser().signIn(GITHUB, 102, "ben");
            for (var f : pool.invokeAll(List.of(one, one, one, one))) {
                assertThat(f.get().get("/account/me").statusCode()).isEqualTo(200);
            }
        }
        assertThat(accountsOf(102)).isEqualTo(1);
    }

    /** Sessions cost memory. Whoever is not signed in gets none, or one that is soon gone. */
    @Test
    void strangersCannotFillTheMemory() {
        var before = sessions().length;
        for (var path : List.of("/login/oauth2/code/github", "/login/oauth2/code/github?error=x&state=y", "/login/oauth2/code/github?code=x&state=y", "/account/me", "/")) {
            browser().get(path);
        }
        assertThat(sessions()).hasSize(before);

        var begun = browser();
        var to = begun.askGitHub();
        assertThat(sessionOf(begun).getMaxInactiveInterval()).isEqualTo(600);
        begun.get(GITHUB.approve(to, 107, "dee"));
        assertThat(begun.get("/account/me").statusCode()).isEqualTo(200);
        assertThat(sessionOf(begun).getMaxInactiveInterval()).isEqualTo(8 * 3600);
    }

    private org.apache.catalina.Session[] sessions() {
        var host = ((TomcatWebServer) context.getWebServer()).getTomcat().getHost();
        return ((org.apache.catalina.Context) host.findChildren()[0]).getManager().findSessions();
    }

    private org.apache.catalina.Session sessionOf(Browser b) {
        return Arrays.stream(sessions()).filter(s -> s.getId().equals(b.cookies.get("__Host-burst"))).findFirst().orElseThrow();
    }

    /** block.sh does this on the server. */
    @Test
    void whoeverIsBlockedStaysOut() {
        var eve = browser().signIn(GITHUB, 108, "eve");
        db.sql("INSERT INTO blocked SELECT github_id, now() FROM accounts WHERE github_id = 108").update();
        db.sql("DELETE FROM accounts WHERE github_id = 108").update();
        assertThat(eve.get("/account/me").statusCode()).isEqualTo(401);
        var again = browser();
        failed(again, GITHUB.approve(again.askGitHub(), 108, "eve-with-a-new-name"));
        assertThat(accountsOf(108)).isZero();
    }

    @Test
    void whatGoesWrongEndsOnThePageWithoutAnAccount() {
        var stranger = browser();
        var theirs = GITHUB.approve(browser().askGitHub(), 103, "cem"); // begun in another browser
        stranger.askGitHub();
        failed(stranger, theirs);

        var changed = browser();
        failed(changed, GITHUB.approve(changed.askGitHub(), 103, "cem").replaceAll("state=.*", "state=x"));

        var refuses = browser();
        var state = FakeGitHub.query(refuses.askGitHub().getRawQuery()).get("state");
        failed(refuses, "/login/oauth2/code/github?error=access_denied&state=" + state);

        var used = browser();
        var to = used.askGitHub();
        failed(used, GITHUB.approve(to, 103, "cem").replaceAll("code=[^&]*", "code=unknown"));

        GITHUB.broken = true;
        var unlucky = browser();
        failed(unlucky, GITHUB.approve(unlucky.askGitHub(), 103, "cem"));
        assertThat(accountsOf(103)).isZero();
    }

    private void failed(Browser b, String back) {
        var r = b.get(back);
        assertThat(r.statusCode()).isEqualTo(302);
        assertThat(r.headers().firstValue("Location").orElseThrow()).endsWith("/?signin=failed#send");
        assertThat(b.get("/account/me").statusCode()).isEqualTo(401);
    }

    @Test
    void theCookieIsNewAndOnlyForThisSite() {
        var b = browser();
        var to = b.askGitHub();
        var before = b.cookies.get("__Host-burst");
        b.get(GITHUB.approve(to, 104, "dan"));
        assertThat(b.cookies.get("__Host-burst")).isNotNull().isNotEqualTo(before);
        assertThat(b.written.get("__Host-burst")).contains("Secure", "HttpOnly", "SameSite=Lax", "Path=/").doesNotContain("Domain");
    }

    @Test
    void someoneWhoOnlyLooksGetsNoSession() {
        var b = browser();
        var r = b.get("/account/me");
        assertThat(r.statusCode()).isEqualTo(401);
        assertThat(r.body()).contains("\"error\"");
        assertThat(b.cookies).doesNotContainKey("__Host-burst");
    }

    @Test
    void anotherSiteCannotPressTheButtons() {
        var b = browser().signIn(GITHUB, 105, "eva");
        assertThat(b.send("POST", "/account/sign-out", null, "X-XSRF-TOKEN", "x").statusCode()).isEqualTo(403);
        assertThat(b.get("/account/me").statusCode()).isEqualTo(200);
        assertThat(b.send("POST", "/account/sign-out", null).statusCode()).isEqualTo(204);
        assertThat(b.get("/account/me").statusCode()).isEqualTo(401);
    }

    @Test
    void gitHubsTokenIsNotKept() {
        browser().signIn(GITHUB, 106, "fay");
        assertThat(tokens).isInstanceOf(SecurityConfig.KeepsNothing.class);
        assertThat(db.sql("SELECT string_agg(a::text, ' ') FROM accounts a").query(String.class).single()).doesNotContain("gho_", "Real Name", "real@example.com");
    }

    @Test
    void saysItsVersionAndNothingElse() {
        assertThat(browser().get("/account/version").body()).isEqualTo("{\"version\":\"dev\"}");
        assertThat(browser().get("/actuator/health").statusCode()).isEqualTo(404);
        assertThat(browser().get("/login").statusCode()).isEqualTo(401);
    }
}
