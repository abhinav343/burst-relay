package io.github.abhinav343.accounts;

import jakarta.persistence.LockModeType;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;

interface AccountRepository extends JpaRepository<Account, UUID> {
    /** Gets the account and makes others who want to change it wait until this transaction is over. */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("SELECT a FROM Account a WHERE a.id = :id")
    Optional<Account> lock(UUID id);

    /**
     * Finds the account of a GitHub user or makes one, in a single step. With "look first, then add", two sign-ins at the same moment
     * would both find nothing and both add.
     */
    @Query(nativeQuery = true, value = """
            INSERT INTO accounts (id, github_id, name, created_at) VALUES (:id, :githubId, :name, :now)
            ON CONFLICT (github_id) DO UPDATE SET name = excluded.name RETURNING id""")
    UUID signIn(UUID id, long githubId, String name, Instant now);
}
