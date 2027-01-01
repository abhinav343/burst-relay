package io.github.abhinav343.accounts;

import io.github.abhinav343.accounts.Problems.Problem;
import jakarta.servlet.http.HttpSession;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.core.user.OAuth2User;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

/** What the page and the scripts call. */
@RestController
class AccountController {
    record Me(String name, Instant createdAt, List<Key> keys) {}

    record Key(UUID id, String name, String starts, Instant createdAt, Instant lastUsedAt) {}

    record Pass(String token, long expiresIn) {}

    record KeyRequest(String name) {}

    private final Settings settings;
    private final AccountService accounts;
    private final Passes passes;
    private final RelayClient relay;

    AccountController(Settings settings, AccountService accounts, Passes passes, RelayClient relay) {
        this.settings = settings;
        this.accounts = accounts;
        this.passes = passes;
        this.relay = relay;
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

    @PostMapping("/account/token")
    Pass token(@AuthenticationPrincipal OAuth2User user) {
        return pass(signedIn(user).getId());
    }

    /** For scripts. It has no session, see SecurityConfig.scripts. */
    @PostMapping("/account/keys/token")
    Pass tokenForKey(@RequestHeader(name = "Authorization", defaultValue = "") String authorization) {
        var key = authorization.startsWith("Bearer ") ? authorization.substring(7) : "";
        return pass(accounts.ownerOf(key).orElseThrow(() -> new Problem(HttpStatus.UNAUTHORIZED, "wrong or missing key")));
    }

    private Pass pass(UUID account) {
        return new Pass(passes.forReceivers(account), Passes.GOOD_FOR.toSeconds());
    }

    @PostMapping("/account/keys")
    @ResponseStatus(HttpStatus.CREATED)
    AccountService.NewKey addKey(@AuthenticationPrincipal OAuth2User user, @RequestBody KeyRequest asked) {
        var account = signedIn(user).getId();
        var name = asked.name() == null ? "" : asked.name().strip();
        if (name.isEmpty() || name.length() > 100 || name.chars().anyMatch(Character::isISOControl)) {
            throw new Problem(HttpStatus.BAD_REQUEST, "name must be 1 to 100 characters long");
        }
        return accounts.addKey(account, name);
    }

    @DeleteMapping("/account/keys/{id}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    void deleteKey(@AuthenticationPrincipal OAuth2User user, @PathVariable UUID id) {
        if (!accounts.deleteKey(signedIn(user).getId(), id)) {
            throw new Problem(HttpStatus.NOT_FOUND, "not found");
        }
    }

    /**
     * The relay goes first. If it does not answer, the account is still there and the person can try again. The other way round, their
     * receivers would go on with nobody left who may stop them.
     */
    @DeleteMapping("/account")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    void delete(@AuthenticationPrincipal OAuth2User user, HttpSession session) {
        var account = signedIn(user).getId();
        relay.remove(account);
        accounts.delete(account);
        session.invalidate();
    }

    /** A session can outlive its account, when that was deleted in another browser. */
    private Account signedIn(OAuth2User user) {
        return accounts.find(UUID.fromString(user.getName())).orElseThrow(Problem::signInFirst);
    }
}
