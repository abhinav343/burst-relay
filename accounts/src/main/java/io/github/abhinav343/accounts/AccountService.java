package io.github.abhinav343.accounts;

import io.github.abhinav343.accounts.Problems.Problem;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Everything that can be done with an account. */
@Service
@Transactional
public class AccountService {
    static final int MAX_KEYS = 5;
    private static final SecureRandom RANDOM = new SecureRandom();

    /** A new key. This is the only time that anybody sees it. */
    record NewKey(UUID id, String name, String key) {}

    private final AccountRepository accounts;
    private final ApiKeyRepository keys;

    AccountService(AccountRepository accounts, ApiKeyRepository keys) {
        this.accounts = accounts;
        this.keys = keys;
    }

    /** Returns the id of this GitHub user's account, and makes the account if it is their first time. Empty if they are blocked. */
    public Optional<UUID> signIn(long githubId, String name) {
        return accounts.signIn(UUID.randomUUID(), githubId, name, Instant.now());
    }

    @Transactional(readOnly = true)
    public Optional<Account> find(UUID id) {
        return accounts.findById(id);
    }

    /** Deletes the account and its keys. The caller has the relay forget the receivers first. */
    public void delete(UUID id) {
        accounts.deleteById(id);
    }

    NewKey addKey(UUID account, String name) {
        // Without the lock, two requests at once could both count four keys.
        accounts.lock(account).orElseThrow(Problem::signInFirst);
        if (keys.countByAccountId(account) >= MAX_KEYS) {
            throw new Problem(HttpStatus.CONFLICT, "you already have " + MAX_KEYS + " keys");
        }
        var random = new byte[32];
        RANDOM.nextBytes(random);
        var key = "brk_" + Base64.getUrlEncoder().withoutPadding().encodeToString(random);
        var saved = keys.save(new ApiKey(account, name, key.substring(0, 8), hash(key), Instant.now()));
        return new NewKey(saved.getId(), name, key);
    }

    /** Returns false if the account has no such key. */
    public boolean deleteKey(UUID account, UUID key) {
        if (keys.deleteByIdAndAccountId(key, account) == 0) {
            return false;
        }
        keys.remember(key, Instant.now());
        return true;
    }

    /** Says whose key this is, if it is one. */
    public Optional<UUID> ownerOf(String key) {
        return keys.findByHash(hash(key)).map(k -> {
            k.usedAt(Instant.now());
            return k.getAccountId();
        });
    }

    /** One quick round is enough: the key is random and far too long to guess. Passwords that people make up need a slow hash. */
    private static byte[] hash(String key) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(key.getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    @Transactional(readOnly = true)
    public List<ApiKey> keysOf(UUID account) {
        return keys.findByAccountIdOrderByCreatedAtAscIdAsc(account);
    }
}
