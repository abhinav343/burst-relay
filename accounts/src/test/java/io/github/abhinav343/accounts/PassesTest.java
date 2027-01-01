package io.github.abhinav343.accounts;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.nimbusds.jose.crypto.ECDSAVerifier;
import com.nimbusds.jwt.SignedJWT;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
import java.security.interfaces.ECPublicKey;
import java.security.spec.ECGenParameterSpec;
import java.time.Instant;
import java.time.InstantSource;
import java.util.Base64;
import java.util.HexFormat;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class PassesTest {
    private static final Instant NOW = Instant.parse("2027-01-10T16:00:00Z");

    static KeyPair pair() {
        try {
            var g = KeyPairGenerator.getInstance("EC");
            g.initialize(new ECGenParameterSpec("secp256r1"));
            return g.generateKeyPair();
        } catch (java.security.GeneralSecurityException e) {
            throw new IllegalStateException(e);
        }
    }

    static String base64(java.security.Key k) {
        return Base64.getEncoder().encodeToString(k.getEncoded());
    }

    /** internal/account in the relay checks exactly this. */
    @Test
    void saysWhatTheRelayExpects() throws Exception {
        var old = pair();
        var now = pair();
        var passes = new Passes(base64(now.getPrivate()), base64(old.getPublic()) + ", " + base64(now.getPublic()), InstantSource.fixed(NOW));
        var who = UUID.randomUUID();
        var p = SignedJWT.parse(passes.forReceivers(who));

        assertThat(p.verify(new ECDSAVerifier((ECPublicKey) now.getPublic()))).isTrue();
        assertThat(p.getHeader().getAlgorithm().getName()).isEqualTo("ES256");
        var sum = MessageDigest.getInstance("SHA-256").digest(now.getPublic().getEncoded());
        assertThat(p.getHeader().getKeyID()).isEqualTo(HexFormat.of().formatHex(sum).substring(0, 16));
        var c = p.getJWTClaimsSet();
        assertThat(c.getClaims().keySet()).containsExactlyInAnyOrder("iss", "aud", "sub", "scope", "iat", "exp");
        assertThat(c.getIssuer()).isEqualTo("burst-accounts");
        assertThat(c.getAudience()).containsExactly("burst-relay");
        assertThat(c.getSubject()).isEqualTo(who.toString());
        assertThat(c.getStringClaim("scope")).isEqualTo("receivers");
        assertThat(c.getIssueTime().toInstant()).isEqualTo(NOW);
        assertThat(c.getExpirationTime().toInstant()).isEqualTo(NOW.plusSeconds(600));
        assertThat(SignedJWT.parse(passes.forRemoval(who)).getJWTClaimsSet().getStringClaim("scope")).isEqualTo("remove");
    }

    @Test
    void aCommaThatWasLeftOverDoesNoHarm() {
        var a = pair();
        for (var keys : new String[] {"," + base64(a.getPublic()), base64(a.getPublic()) + " ,", ",," + base64(a.getPublic())}) {
            assertThat(new Passes(base64(a.getPrivate()), keys, InstantSource.system()).forReceivers(UUID.randomUUID())).isNotEmpty();
        }
    }

    @Test
    void doesNotStartWithKeysThatDoNotFit() {
        var a = pair();
        var b = pair();
        var secret = base64(a.getPrivate());
        for (var wrong : new String[][] {{secret, base64(b.getPublic())}, {"hello", base64(a.getPublic())}, {secret, "hello"}, {secret, ""}, {base64(a.getPublic()), secret}}) {
            assertThatThrownBy(() -> new Passes(wrong[0], wrong[1], InstantSource.system())).isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("ACCOUNTS_").hasMessageNotContaining(secret.substring(0, 20));
        }
    }
}
