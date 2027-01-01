package io.github.abhinav343.accounts;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;

/** Stands in for GitHub and is as strict as the real one. */
final class FakeGitHub {
    static final String CLIENT = "client", SECRET = "client-secret";

    private record Approval(long id, String name, Map<String, String> asked) {}

    private final HttpServer server;
    private final Map<String, Approval> codes = new ConcurrentHashMap<>(), tokens = new ConcurrentHashMap<>();
    volatile boolean broken;

    FakeGitHub() {
        try {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.createContext("/login/oauth/access_token", this::token);
        server.createContext("/user", this::user);
        server.start();
    }

    String url(String path) {
        return "http://127.0.0.1:" + server.getAddress().getPort() + path;
    }

    /** What happens when a person says yes at GitHub: the address they are sent back to. */
    String approve(URI authorize, long id, String name) {
        var asked = query(authorize.getRawQuery());
        var code = UUID.randomUUID().toString();
        codes.put(code, new Approval(id, name, asked));
        return URI.create(asked.get("redirect_uri")).getPath() + "?code=" + code + "&state=" + asked.get("state");
    }

    static Map<String, String> query(String raw) {
        var out = new HashMap<String, String>();
        for (var pair : raw.split("&")) {
            var at = pair.indexOf('=');
            out.put(pair.substring(0, at), URLDecoder.decode(pair.substring(at + 1), StandardCharsets.UTF_8));
        }
        return out;
    }

    private void token(HttpExchange x) throws IOException {
        var form = query(new String(x.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
        var basic = "Basic " + Base64.getEncoder().encodeToString((CLIENT + ":" + SECRET).getBytes(StandardCharsets.UTF_8));
        var known = basic.equals(x.getRequestHeaders().getFirst("Authorization"))
                || CLIENT.equals(form.get("client_id")) && SECRET.equals(form.get("client_secret"));
        var a = form.get("code") == null ? null : codes.remove(form.get("code")); // a code works once
        if (broken) {
            answer(x, 500, "{}");
        } else if (!known || a == null || !a.asked.get("redirect_uri").equals(form.get("redirect_uri"))
                || !a.asked.get("code_challenge").equals(challenge(form.get("code_verifier")))) {
            answer(x, 200, "{\"error\":\"bad_verification_code\",\"error_description\":\"no\"}"); // GitHub says 200 here
        } else if (!String.valueOf(x.getRequestHeaders().getFirst("Accept")).contains("json")) {
            answer(x, 200, "access_token=x&token_type=bearer");
        } else {
            var token = "gho_" + UUID.randomUUID();
            tokens.put(token, a);
            answer(x, 200, "{\"access_token\":\"" + token + "\",\"scope\":\"\",\"token_type\":\"bearer\"}");
        }
    }

    private void user(HttpExchange x) throws IOException {
        var a = tokens.get(String.valueOf(x.getRequestHeaders().getFirst("Authorization")).replace("Bearer ", ""));
        if (a == null) {
            answer(x, 401, "{\"message\":\"Bad credentials\"}");
        } else {
            answer(x, 200, "{\"login\":\"" + a.name + "\",\"id\":" + a.id + ",\"name\":\"Real Name\",\"email\":\"real@example.com\"}");
        }
    }

    private static String challenge(String verifier) {
        try {
            var sum = MessageDigest.getInstance("SHA-256").digest(String.valueOf(verifier).getBytes(StandardCharsets.US_ASCII));
            return Base64.getUrlEncoder().withoutPadding().encodeToString(sum);
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    static void answer(HttpExchange x, int status, String json) throws IOException {
        x.getResponseHeaders().set("Content-Type", "application/json");
        var body = json.getBytes(StandardCharsets.UTF_8);
        x.sendResponseHeaders(status, body.length == 0 ? -1 : body.length);
        try (var out = x.getResponseBody()) {
            out.write(body);
        }
    }
}
