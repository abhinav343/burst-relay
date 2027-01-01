package io.github.abhinav343.accounts;

import static org.assertj.core.api.Assertions.assertThat;

import com.jayway.jsonpath.JsonPath;
import com.nimbusds.jwt.SignedJWT;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class DeleteAccountTest extends ServerTest {
    @AfterEach
    void mend() {
        RELAY.answer = 204;
    }

    private static String subject(Browser b) throws Exception {
        return SignedJWT.parse(JsonPath.read(b.send("POST", "/account/token", null).body(), "$.token")).getJWTClaimsSet().getSubject();
    }

    @Test
    void everythingGoesAndSigningUpAgainStartsNew() throws Exception {
        var ann = browser().signIn(GITHUB, 301, "ann");
        var other = browser().signIn(GITHUB, 301, "ann");
        var id = subject(ann);
        var key = JsonPath.<String>read(ann.send("POST", "/account/keys", "{\"name\":\"k\"}").body(), "$.key");

        assertThat(ann.send("DELETE", "/account", null).statusCode()).isEqualTo(204);
        var pass = SignedJWT.parse(RELAY.passes.getLast()).getJWTClaimsSet();
        assertThat(pass.getSubject()).isEqualTo(id);
        assertThat(pass.getStringClaim("scope")).isEqualTo("remove");
        assertThat(accountsOf(301)).isZero();

        assertThat(ann.get("/account/me").statusCode()).isEqualTo(401);
        for (var call : List.of("GET /account/me", "POST /account/token", "DELETE /account")) { // the other browser is still signed in
            assertThat(other.send(call.split(" ")[0], call.split(" ")[1], null).statusCode()).as(call).isEqualTo(401);
        }
        assertThat(other.send("POST", "/account/keys", "{\"name\":\"k\"}").statusCode()).isEqualTo(401);
        assertThat(browser().send("POST", "/account/keys/token", null, "Authorization", "Bearer " + key).statusCode()).isEqualTo(401);
        assertThat(subject(browser().signIn(GITHUB, 301, "ann"))).isNotEqualTo(id); // the relay does not let the old one back in
    }

    @Test
    void nothingGoesIfTheRelayDoesNotAnswer() {
        var ben = browser().signIn(GITHUB, 302, "ben");
        for (var status : new int[] {500, 401, 302}) {
            RELAY.answer = status;
            var r = ben.send("DELETE", "/account", null);
            assertThat(r.statusCode()).isEqualTo(503);
            assertThat(r.body()).contains("try again");
        }
        assertThat(ben.get("/account/me").statusCode()).isEqualTo(200);
        RELAY.answer = 204;
        assertThat(ben.send("DELETE", "/account", null).statusCode()).isEqualTo(204);
    }
}
