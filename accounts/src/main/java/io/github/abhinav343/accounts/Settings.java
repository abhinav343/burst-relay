package io.github.abhinav343.accounts;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * What application.yaml says under "accounts".
 *
 * @param site the address people see, such as https://relay.example.com
 * @param relay where the relay is, seen from here
 * @param signingKey see {@link Passes}
 * @param checkKeys see {@link Passes}
 */
@ConfigurationProperties("accounts")
public record Settings(String site, String version, String relay, String signingKey, String checkKeys, GitHub github) {
    public record GitHub(String clientId, String clientSecret, String authorize, String token, String user) {}

    public Settings {
        if (!site.startsWith("https://") || site.endsWith("/")) {
            throw new IllegalArgumentException("SITE must start with https:// and not end with a slash");
        }
    }
}
