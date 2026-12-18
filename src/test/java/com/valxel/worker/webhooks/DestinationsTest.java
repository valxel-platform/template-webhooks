package com.valxel.worker.webhooks;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.Map;
import org.junit.jupiter.api.Test;

class DestinationsTest {

    @Test
    void aSavedUrlIsHttpsToAPublicHostWithNoCredentials() {
        assertThat(Destinations.parse("https://hooks.partner.example/in?x=1").getHost()).isEqualTo("hooks.partner.example");
        assertThat(Destinations.parse("https://93.184.216.34:8443/in").getPort()).isEqualTo(8443);
        for (String bad : new String[] {"http://partner.example/in", "ftp://partner.example", "https://user:pw@partner.example/",
                "https:///nohost", "https://partner.example/#x", "https://localhost/in", "https://db.internal/",
                "https://svc.ns.svc.cluster.local/", "https://127.0.0.1/", "https://10.1.2.3/", "https://169.254.169.254/latest",
                "https://[::1]/", "https://[fd00::1]/", "not a url", "", "https://partner.example/" + "a".repeat(2048)}) {
            assertThatThrownBy(() -> Destinations.parse(bad)).as(bad).isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> Destinations.parse(null)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void aConnectionGoesOnlyToPublicAddresses() throws Exception {
        Map<String, String[]> dns = Map.of(
                "public.example", new String[] {"93.184.216.34", "2606:2800:220:1:248:1893:25c8:1946"},
                "rebind.example", new String[] {"93.184.216.34", "10.0.0.7"},
                "metadata.example", new String[] {"169.254.169.254"},
                "mapped.example", new String[] {"::ffff:10.0.0.1"},
                "nat64.example", new String[] {"64:ff9b::a00:1"},
                "cgnat.example", new String[] {"100.64.0.1"});
        Destinations d = new Destinations(host -> {
            String[] ips = dns.get(host);
            if (ips == null) {
                return new InetAddress[0];
            }
            InetAddress[] out = new InetAddress[ips.length];
            for (int i = 0; i < ips.length; i++) {
                out[i] = InetAddress.getByName(ips[i]);
            }
            return out;
        });
        assertThat(d.resolve("public.example")).hasSize(2);
        for (String host : new String[] {"rebind.example", "metadata.example", "mapped.example", "nat64.example", "cgnat.example"}) {
            assertThatThrownBy(() -> d.resolve(host)).as(host).isInstanceOf(Destinations.BlockedAddressException.class);
        }
        assertThatThrownBy(() -> d.resolve("nowhere.example")).isInstanceOf(UnknownHostException.class)
                .isNotInstanceOf(Destinations.BlockedAddressException.class);
    }

    @Test
    void everyNonPublicRangeIsRefused() throws Exception {
        for (String ip : new String[] {"0.1.2.3", "10.0.0.1", "127.0.0.1", "100.127.255.255", "169.254.1.1", "172.16.0.1",
                "172.31.255.255", "192.0.0.8", "192.0.2.1", "192.88.99.1", "192.168.1.1", "198.18.0.1", "198.51.100.1",
                "203.0.113.1", "224.0.0.1", "240.0.0.1", "255.255.255.255", "::", "::1", "fe80::1", "fc00::1", "fd12::1",
                "2001:db8::1", "2001:0:4136:e378::1", "2002:a00:1::1", "::10.0.0.1", "ff02::1"}) {
            assertThat(Destinations.isPublic(InetAddress.getByName(ip))).as(ip).isFalse();
        }
        for (String ip : new String[] {"93.184.216.34", "8.8.8.8", "172.32.0.1", "100.128.0.1", "2606:4700::1111"}) {
            assertThat(Destinations.isPublic(InetAddress.getByName(ip))).as(ip).isTrue();
        }
    }
}
