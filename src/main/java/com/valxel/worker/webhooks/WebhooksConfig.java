package com.valxel.worker.webhooks;

import java.time.Duration;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * The signing key (app.webhooks.signing-key, WEBHOOKS_SIGNING_KEY from the secret store; the worker
 * refuses to start without one) and the HTTPS transport behind the SSRF guard.
 */
@Configuration(proxyBeanMethods = false)
public class WebhooksConfig {

    @Bean
    Signer signer(@Value("${app.webhooks.signing-key:}") String key) {
        return new Signer(key);
    }

    @Bean(destroyMethod = "close")
    HttpTransport transport(@Value("${app.webhooks.connect-timeout:PT5S}") Duration connect,
            @Value("${app.webhooks.response-timeout:PT10S}") Duration response) {
        return new HttpTransport(Destinations.system(), connect, response);
    }
}
