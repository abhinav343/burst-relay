package io.github.abhinav343.accounts;

import com.nimbusds.jose.JOSEException;
import com.nimbusds.jose.JOSEObjectType;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.ECDSASigner;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.MessageDigest;
import java.security.Signature;
import java.security.interfaces.ECPrivateKey;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.time.Duration;
import java.time.InstantSource;
import java.util.Base64;
import java.util.Date;
import java.util.HexFormat;
import java.util.UUID;

/**
 * Makes the passes that the relay believes. Only this service has the private key, so only it can make them. The relay has the public
 * keys and can only check.
 */
final class Passes {
    static final Duration GOOD_FOR = Duration.ofMinutes(10);

    private final ECPrivateKey key;
    private final String keyName;
    private final InstantSource clock;

    /**
     * @param signingKey the private key, in base64
     * @param checkKeys the public keys the relay has, in base64 with commas between them. One of them must fit, or every pass would be
     *     refused, and it is better to hear that at the start.
     */
    Passes(String signingKey, String checkKeys, InstantSource clock) {
        this.clock = clock;
        try {
            key = (ECPrivateKey) KeyFactory.getInstance("EC").generatePrivate(new PKCS8EncodedKeySpec(Base64.getDecoder().decode(signingKey.strip())));
        } catch (GeneralSecurityException | IllegalArgumentException _) { // what is wrong could show the key
            throw new IllegalArgumentException("ACCOUNTS_SIGNING_KEY is not a private key");
        }
        keyName = nameOfTheOneThatFits(checkKeys);
    }

    private String nameOfTheOneThatFits(String checkKeys) {
        try {
            var signer = Signature.getInstance("SHA256withECDSA");
            signer.initSign(key);
            signer.update(new byte[] {1});
            var signed = signer.sign();
            for (var one : checkKeys.split(",")) {
                if (one.isBlank()) {
                    continue; // a comma that was left over, which the relay lets pass too
                }
                var der = Base64.getDecoder().decode(one.strip());
                signer.initVerify(KeyFactory.getInstance("EC").generatePublic(new X509EncodedKeySpec(der)));
                signer.update(new byte[] {1});
                if (signer.verify(signed)) {
                    return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(der), 0, 8);
                }
            }
        } catch (GeneralSecurityException | IllegalArgumentException _) {
            throw new IllegalArgumentException("ACCOUNTS_CHECK_KEYS has something that is not a public key");
        }
        throw new IllegalArgumentException("none of ACCOUNTS_CHECK_KEYS belongs to ACCOUNTS_SIGNING_KEY");
    }

    /** For managing the account's own receivers. */
    String forReceivers(UUID account) {
        return make(account, "receivers");
    }

    /** For deleting everything the account has at the relay. People never get to see this one. */
    String forRemoval(UUID account) {
        return make(account, "remove");
    }

    private String make(UUID account, String scope) {
        var now = clock.instant();
        var pass = new SignedJWT(
                new JWSHeader.Builder(JWSAlgorithm.ES256).type(JOSEObjectType.JWT).keyID(keyName).build(),
                new JWTClaimsSet.Builder().issuer("burst-accounts").audience("burst-relay").subject(account.toString()).claim("scope", scope)
                        .issueTime(Date.from(now)).expirationTime(Date.from(now.plus(GOOD_FOR))).build());
        try {
            pass.sign(new ECDSASigner(key));
        } catch (JOSEException e) {
            throw new IllegalStateException(e);
        }
        return pass.serialize();
    }
}
