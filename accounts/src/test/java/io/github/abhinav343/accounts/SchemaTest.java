package io.github.abhinav343.accounts;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class SchemaTest extends ServerTest {
    /** That the service started at all means that Hibernate agrees with the tables. This checks where they are. */
    @Test
    void everythingIsInOurOwnSchema() {
        assertThat(db.sql("SELECT table_name FROM information_schema.tables WHERE table_schema = 'accounts' ORDER BY 1").query(String.class).list())
                .containsExactly("accounts", "api_keys", "blocked", "flyway_schema_history", "removed_keys");
        assertThat(db.sql("SELECT count(*) FROM information_schema.tables WHERE table_schema = 'public'").query(Long.class).single()).isZero();
    }
}
