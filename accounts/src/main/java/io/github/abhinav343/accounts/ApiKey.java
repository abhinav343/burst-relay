package io.github.abhinav343.accounts;

import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

/** Lets a script act for an account. Only a hash of the key is kept, so nobody can read it back, and neither can we. */
@Entity
@Table(name = "api_keys")
public class ApiKey {
    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;
    private UUID accountId;
    private String name;
    private String starts;
    private byte[] hash;
    private Instant createdAt;
    private Instant lastUsedAt;

    protected ApiKey() {} // for Hibernate

    ApiKey(UUID accountId, String name, String starts, byte[] hash, Instant createdAt) {
        this.accountId = accountId;
        this.name = name;
        this.starts = starts;
        this.hash = hash;
        this.createdAt = createdAt;
    }

    public UUID getId() {
        return id;
    }

    public UUID getAccountId() {
        return accountId;
    }

    public String getName() {
        return name;
    }

    public String getStarts() {
        return starts;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getLastUsedAt() {
        return lastUsedAt;
    }

    void usedAt(Instant now) {
        lastUsedAt = now;
    }
}
