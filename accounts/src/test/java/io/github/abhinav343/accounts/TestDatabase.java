package io.github.abhinav343.accounts;

import java.net.URI;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.UUID;

/** A database of its own on the server in TEST_DATABASE_URL. It is removed at the end. */
final class TestDatabase {
    final String url, user, password;
    private final String server, name = "t_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);

    TestDatabase() {
        var given = System.getenv("TEST_DATABASE_URL");
        if (given == null) {
            throw new IllegalStateException("TEST_DATABASE_URL is not set");
        }
        var u = URI.create(given);
        var who = u.getUserInfo().split(":", 2);
        user = who[0];
        password = who.length > 1 ? who[1] : "";
        server = "jdbc:postgresql://" + u.getHost() + ":" + u.getPort() + "/";
        url = server + name;
        run("CREATE DATABASE " + name);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> run("DROP DATABASE " + name + " WITH (FORCE)")));
    }

    private void run(String sql) {
        try (Connection c = DriverManager.getConnection(server + "postgres", user, password); var s = c.createStatement()) {
            s.execute(sql);
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }
}
