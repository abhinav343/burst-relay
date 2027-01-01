package io.github.abhinav343.accounts;

import io.github.abhinav343.accounts.Problems.Problem;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

/** The one thing this service asks of the relay. */
@Component
class RelayClient {
    private final RestClient relay;
    private final Passes passes;

    RelayClient(Settings settings, Passes passes) {
        this.relay = RestClient.builder().baseUrl(settings.relay()).requestFactory(SecurityConfig.patient()).build();
        this.passes = passes;
    }

    /** Deletes the account's receivers, and keeps passes that are still around from adding new ones. */
    void remove(UUID account) {
        try {
            var answer = relay.delete().uri("/v1/owner").header("Authorization", "Bearer " + passes.forRemoval(account)).retrieve().toBodilessEntity();
            if (answer.getStatusCode().is2xxSuccessful()) {
                return;
            }
        } catch (RestClientException _) {
            // the same to whoever is waiting
        }
        throw new Problem(HttpStatus.SERVICE_UNAVAILABLE, "the relay does not answer right now, so nothing was deleted; try again in a minute");
    }
}
