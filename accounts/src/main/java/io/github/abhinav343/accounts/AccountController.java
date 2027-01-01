package io.github.abhinav343.accounts;

import io.github.abhinav343.accounts.Problems.Problem;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.core.user.OAuth2User;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

/** What the page and the scripts call. */
@RestController
class AccountController {
    record Me(String name, Instant createdAt, List<Key> keys) {}

    record Key(UUID id, String name, String starts, Instant createdAt, Instant lastUsedAt) {}

    private final Settings settings;
    private final AccountService accounts;

    AccountController(Settings settings, AccountService accounts) {
        this.settings = settings;
        this.accounts = accounts;
    }

    @GetMapping("/account/version")
    Map<String, String> version() {
        return Map.of("version", settings.version());
    }

    @GetMapping("/account/me")
    Me me(@AuthenticationPrincipal OAuth2User user) {
        var a = signedIn(user);
        var keys = accounts.keysOf(a.getId()).stream().map(k -> new Key(k.getId(), k.getName(), k.getStarts(), k.getCreatedAt(), k.getLastUsedAt()));
        return new Me(a.getName(), a.getCreatedAt(), keys.toList());
    }

    /** A session can outlive its account, when that was deleted in another browser. */
    private Account signedIn(OAuth2User user) {
        return accounts.find(UUID.fromString(user.getName())).orElseThrow(() -> new Problem(HttpStatus.UNAUTHORIZED, "sign in first"));
    }
}
