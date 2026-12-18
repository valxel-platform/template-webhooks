package com.valxel.worker.webhooks;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class SignerTest {

    @Test
    void signsTheStandardWebhooksWay() {
        // The specification's own example (standardwebhooks.com), so partners' libraries verify it.
        assertThat(Signer.signature("whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw", "msg_p5jXN8AQM9LWM0D4loKWxJek", 1614265330L,
                "{\"test\": 2432232314}".getBytes(StandardCharsets.UTF_8)))
                .isEqualTo("v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE=");
    }

    @Test
    void eachSubscriptionHasItsOwnSecretAndANewVersionRotatesIt() {
        Signer signer = new Signer("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=");
        String one = signer.secret("sub-1", 1);
        assertThat(one).startsWith("whsec_").isEqualTo(signer.secret("sub-1", 1));
        assertThat(one).isNotEqualTo(signer.secret("sub-1", 2)).isNotEqualTo(signer.secret("sub-2", 1));
    }

    @Test
    void refusesAWeakOrMissingKey() {
        assertThatThrownBy(() -> new Signer("")).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> new Signer(null)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> new Signer("c2hvcnQ=")).hasMessageContaining("32 bytes");
        assertThatThrownBy(() -> new Signer("not base64!")).hasMessageContaining("base64");
    }
}
