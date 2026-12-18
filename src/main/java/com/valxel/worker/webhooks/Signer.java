package com.valxel.worker.webhooks;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.util.Base64;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * Signs deliveries the Standard Webhooks way (standardwebhooks.com), so partners verify them with
 * any of its libraries: headers {@code webhook-id}, {@code webhook-timestamp} and {@code
 * webhook-signature: v1,<base64 HMAC-SHA256 of "id.timestamp.body">}.
 *
 * <p>Each subscription's secret is derived, never stored or sent in an event: {@code whsec_} and the
 * base64 of HMAC-SHA256(the product's webhook key, {@code "valxel.webhooks:<subscription id>:<version>"}).
 * The key comes from the secret store (WEBHOOKS_SIGNING_KEY, base64, 32 bytes or more). The product's
 * service, which holds the same key, shows a partner their secret once ({@link #secret}); rotating it
 * is saving the subscription with the next {@code secret_version}.
 */
public final class Signer {

    public static final String PREFIX = "whsec_";
    private final byte[] key;

    public Signer(String base64Key) {
        byte[] k;
        try {
            k = Base64.getDecoder().decode(base64Key == null ? "" : base64Key.strip());
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException("WEBHOOKS_SIGNING_KEY must be base64");
        }
        if (k.length < 32) {
            throw new IllegalStateException("WEBHOOKS_SIGNING_KEY must be at least 32 bytes (base64), from the secret store");
        }
        this.key = k;
    }

    /** The subscription's signing secret, as the partner configures it. */
    public String secret(String subscriptionId, int version) {
        return PREFIX + Base64.getEncoder().encodeToString(
                hmac(key, ("valxel.webhooks:" + subscriptionId + ":" + version).getBytes(StandardCharsets.UTF_8)));
    }

    /** The webhook-signature header for this delivery. */
    public static String signature(String secret, String id, long timestamp, byte[] body) {
        byte[] k = Base64.getDecoder().decode(secret.startsWith(PREFIX) ? secret.substring(PREFIX.length()) : secret);
        byte[] head = (id + "." + timestamp + ".").getBytes(StandardCharsets.UTF_8);
        byte[] signed = new byte[head.length + body.length];
        System.arraycopy(head, 0, signed, 0, head.length);
        System.arraycopy(body, 0, signed, head.length, body.length);
        return "v1," + Base64.getEncoder().encodeToString(hmac(k, signed));
    }

    private static byte[] hmac(byte[] k, byte[] data) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(k, "HmacSHA256"));
            return mac.doFinal(data);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException(e);
        }
    }
}
