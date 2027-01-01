package io.github.abhinav343.accounts;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * What application.yaml says under "accounts".
 *
 * @param site the address people see, such as https://relay.example.com
 */
@ConfigurationProperties("accounts")
public record Settings(String site, String version, GitHub github) {
    public record GitHub(String clientId, String clientSecret, String authorize, String token, String user) {}

    public Settings {
        if (!site.startsWith("https://") || site.endsWith("/")) {
            throw new IllegalArgumentException("SITE must start with https:// and not end with a slash");
        }
    }
}
