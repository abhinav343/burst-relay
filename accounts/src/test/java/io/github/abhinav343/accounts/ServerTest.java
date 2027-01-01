package io.github.abhinav343.accounts;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/** Starts the whole service once for all tests. Each test uses people of its own. */
@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT)
abstract class ServerTest {
    static final FakeGitHub GITHUB = new FakeGitHub();
    static final FakeRelay RELAY = new FakeRelay();
    static final TestDatabase DATABASE = new TestDatabase();

    @LocalServerPort
    int port;

    @Autowired
    JdbcClient db;

    @DynamicPropertySource
    static void settings(DynamicPropertyRegistry r) {
        r.add("SITE", () -> "https://burst.example");
        r.add("DATABASE_URL", () -> DATABASE.url);
        r.add("DATABASE_USER", () -> DATABASE.user);
        r.add("DATABASE_PASSWORD", () -> DATABASE.password);
        r.add("GITHUB_CLIENT_ID", () -> FakeGitHub.CLIENT);
        r.add("GITHUB_CLIENT_SECRET", () -> FakeGitHub.SECRET);
        r.add("GITHUB_TOKEN_URL", () -> GITHUB.url("/login/oauth/access_token"));
        r.add("GITHUB_USER_URL", () -> GITHUB.url("/user"));
        var keys = PassesTest.pair();
        r.add("ACCOUNTS_SIGNING_KEY", () -> PassesTest.base64(keys.getPrivate()));
        r.add("ACCOUNTS_CHECK_KEYS", () -> PassesTest.base64(keys.getPublic()));
        r.add("RELAY_URL", RELAY::url);
        r.add("management.server.port", () -> 0);
    }

    Browser browser() {
        return new Browser(port);
    }

    long accountsOf(long githubId) {
        return db.sql("SELECT count(*) FROM accounts WHERE github_id = ?").param(githubId).query(Long.class).single();
    }
}
