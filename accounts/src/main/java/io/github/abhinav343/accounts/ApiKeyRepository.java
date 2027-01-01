package io.github.abhinav343.accounts;

import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

interface ApiKeyRepository extends JpaRepository<ApiKey, UUID> {
    List<ApiKey> findByAccountIdOrderByCreatedAtAscIdAsc(UUID accountId);
}
