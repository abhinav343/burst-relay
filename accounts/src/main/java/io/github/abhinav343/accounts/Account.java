package io.github.abhinav343.accounts;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

/** A person who signed in at least once. This is all that is kept about them. */
@Entity
@Table(name = "accounts")
public class Account {
    @Id
    private UUID id;
    private long githubId;
    private String name;
    private Instant createdAt;

    protected Account() {} // for Hibernate

    public UUID getId() {
        return id;
    }

    public String getName() {
        return name;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }
}
