package io.github.abhinav343.accounts;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

interface ApiKeyRepository extends JpaRepository<ApiKey, UUID> {
    Optional<ApiKey> findByHash(byte[] hash);

    long countByAccountId(UUID accountId);

    long deleteByIdAndAccountId(UUID id, UUID accountId);

    List<ApiKey> findByAccountIdOrderByCreatedAtAscIdAsc(UUID accountId);
}
