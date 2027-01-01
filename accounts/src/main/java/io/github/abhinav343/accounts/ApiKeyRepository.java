package io.github.abhinav343.accounts;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;

interface ApiKeyRepository extends JpaRepository<ApiKey, UUID> {
    Optional<ApiKey> findByHash(byte[] hash);

    long countByAccountId(UUID accountId);

    long deleteByIdAndAccountId(UUID id, UUID accountId);

    /** Notes that this key was deleted, so that an older backup does not bring it back. */
    @Modifying
    @Query(nativeQuery = true, value = "INSERT INTO removed_keys (id, removed_at) VALUES (:id, :now)")
    void remember(UUID id, Instant now);

    List<ApiKey> findByAccountIdOrderByCreatedAtAscIdAsc(UUID accountId);
}
