package io.github.abhinav343.accounts;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/** Stands in for the relay and remembers who was removed. */
final class FakeRelay {
    final List<String> passes = new CopyOnWriteArrayList<>();
    volatile int answer = 204;
    private final HttpServer server;

    FakeRelay() {
        try {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        server.createContext("/v1/owner", x -> {
            if (x.getRequestMethod().equals("DELETE")) {
                passes.add(x.getRequestHeaders().getFirst("Authorization").replace("Bearer ", ""));
            }
            x.sendResponseHeaders(answer, -1);
            x.close();
        });
        server.start();
    }

    String url() {
        return "http://127.0.0.1:" + server.getAddress().getPort();
    }
}
