package io.github.abhinav343.accounts;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

/** One person's browser behind Caddy. It keeps cookies, also those that only travel over HTTPS. */
final class Browser {
    private static final HttpClient HTTP = HttpClient.newHttpClient();
    private static final AtomicInteger NEXT = new AtomicInteger();

    final Map<String, String> cookies = new LinkedHashMap<>();
    final Map<String, String> written = new LinkedHashMap<>(); // each cookie as the server wrote it
    private final int port;
    private final String address = "203.0." + NEXT.incrementAndGet() + ".7";

    Browser(int port) {
        this.port = port;
    }

    HttpResponse<String> get(String path, String... headers) {
        return send("GET", path, null, headers);
    }

    /** Sends what the page would send, with the proof that it comes from the page. */
    HttpResponse<String> send(String method, String path, String body, String... headers) {
        var r = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                .method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body))
                .header("X-Forwarded-Proto", "https").header("X-Forwarded-For", address);
        if (body != null) {
            r.header("Content-Type", "application/json");
        }
        if (!cookies.isEmpty()) {
            r.header("Cookie", cookies.entrySet().stream().map(c -> c.getKey() + "=" + c.getValue()).collect(Collectors.joining("; ")));
        }
        if (!method.equals("GET") && cookies.containsKey("XSRF-TOKEN")) {
            r.header("X-XSRF-TOKEN", cookies.get("XSRF-TOKEN"));
        }
        if (headers.length > 0) {
            for (var i = 0; i < headers.length; i += 2) {
                r.setHeader(headers[i], headers[i + 1]);
            }
        }
        try {
            var got = HTTP.send(r.build(), HttpResponse.BodyHandlers.ofString());
            for (var line : got.headers().allValues("Set-Cookie")) {
                var name = line.substring(0, line.indexOf('='));
                var value = line.substring(line.indexOf('=') + 1, line.contains(";") ? line.indexOf(';') : line.length());
                written.put(name, line);
                if (value.isEmpty() || line.contains("Max-Age=0")) {
                    cookies.remove(name);
                } else {
                    cookies.put(name, value);
                }
            }
            return got;
        } catch (java.io.IOException | InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    /** Presses "Sign in with GitHub" and says where that leads. */
    URI askGitHub(String... headers) {
        var r = get("/oauth2/authorization/github", headers);
        assertThat(r.statusCode()).isEqualTo(302);
        return URI.create(r.headers().firstValue("Location").orElseThrow());
    }

    Browser signIn(FakeGitHub github, long id, String name) {
        var back = get(github.approve(askGitHub(), id, name));
        assertThat(back.statusCode()).isEqualTo(302);
        assertThat(back.headers().firstValue("Location")).hasValueSatisfying(l -> assertThat(l).endsWith("/#send"));
        get("/account/me"); // as the page does; brings the XSRF-TOKEN cookie
        return this;
    }
}
