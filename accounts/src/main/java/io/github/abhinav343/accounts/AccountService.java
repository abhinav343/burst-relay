package io.github.abhinav343.accounts;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Everything that can be done with an account. */
@Service
@Transactional
public class AccountService {
    private final AccountRepository accounts;
    private final ApiKeyRepository keys;

    AccountService(AccountRepository accounts, ApiKeyRepository keys) {
        this.accounts = accounts;
        this.keys = keys;
    }

    /** Returns the id of this GitHub user's account, and makes the account if it is their first time. */
    public UUID signIn(long githubId, String name) {
        return accounts.signIn(UUID.randomUUID(), githubId, name, Instant.now());
    }

    @Transactional(readOnly = true)
    public Optional<Account> find(UUID id) {
        return accounts.findById(id);
    }

    @Transactional(readOnly = true)
    public List<ApiKey> keysOf(UUID account) {
        return keys.findByAccountIdOrderByCreatedAtAscIdAsc(account);
    }
}
