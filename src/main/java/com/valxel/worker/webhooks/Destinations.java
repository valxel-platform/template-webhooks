package com.valxel.worker.webhooks;

import java.net.Inet4Address;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.UnknownHostException;
import java.util.Locale;

/**
 * The SSRF guard: where a partner's webhook may go. A subscription's URL is checked when it's saved
 * ({@link #parse}); every connection is checked when it's made ({@link #resolve}), because that's
 * where it matters: the HTTP client connects only to the addresses this returns, so a name that
 * resolves to the product's own network (now, or after a DNS change) is refused, and the address
 * checked is the address used.
 *
 * <p>Refused: anything but https; a URL with a user or password; and any address that isn't on the
 * public internet (loopback, private, link-local and cloud metadata, carrier-grade NAT, multicast,
 * reserved and documentation ranges, unique-local IPv6, and IPv6 forms that carry an IPv4 address).
 * If any of a name's addresses is refused, the name is.
 */
public final class Destinations {

    static final int MAX_URL = 2048;

    /** How names become addresses: the system resolver, or a fixed one in tests. */
    @FunctionalInterface
    public interface Resolver {
        InetAddress[] resolve(String host) throws UnknownHostException;
    }

    /** A name whose addresses aren't all public: never connected to. */
    public static final class BlockedAddressException extends UnknownHostException {
        public BlockedAddressException(String host) {
            super("not a public address: " + host);
        }
    }

    private final Resolver resolver;

    public Destinations(Resolver resolver) {
        this.resolver = resolver;
    }

    public static Destinations system() {
        return new Destinations(InetAddress::getAllByName);
    }

    /** A subscription's URL as saved: https, a host, no credentials; an address literal must be public. */
    public static URI parse(String url) {
        if (url == null || url.isBlank() || url.length() > MAX_URL) {
            throw new IllegalArgumentException("a URL of at most " + MAX_URL + " characters");
        }
        URI uri;
        try {
            uri = new URI(url.strip());
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException("not a URL");
        }
        if (!"https".equals(uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT))) {
            throw new IllegalArgumentException("https only");
        }
        if (uri.getHost() == null || uri.getHost().isBlank()) {
            throw new IllegalArgumentException("a host name");
        }
        if (uri.getRawUserInfo() != null) {
            throw new IllegalArgumentException("no user or password in the URL");
        }
        if (uri.getRawFragment() != null) {
            throw new IllegalArgumentException("no fragment");
        }
        String host = uri.getHost().toLowerCase(Locale.ROOT);
        if (host.equals("localhost") || host.endsWith(".localhost") || host.endsWith(".local")
                || host.endsWith(".internal") || host.endsWith(".cluster.local")) {
            throw new IllegalArgumentException("a public host");
        }
        if (literal(host)) {
            try {
                if (!isPublic(InetAddress.getByName(host))) {
                    throw new IllegalArgumentException("a public address");
                }
            } catch (UnknownHostException e) {
                throw new IllegalArgumentException("not a URL");
            }
        }
        return uri;
    }

    /** The host's addresses, all public, for the connection to use; otherwise refused. */
    public InetAddress[] resolve(String host) throws UnknownHostException {
        InetAddress[] all = resolver.resolve(host);
        if (all == null || all.length == 0) {
            throw new UnknownHostException(host);
        }
        for (InetAddress a : all) {
            if (!isPublic(a)) {
                throw new BlockedAddressException(host);
            }
        }
        return all;
    }

    private static boolean literal(String host) {
        return host.startsWith("[") || host.contains(":") || host.matches("[0-9.]+");
    }

    static boolean isPublic(InetAddress a) {
        if (a.isAnyLocalAddress() || a.isLoopbackAddress() || a.isLinkLocalAddress() || a.isSiteLocalAddress()
                || a.isMulticastAddress()) {
            return false;
        }
        byte[] b = a.getAddress();
        if (a instanceof Inet4Address) {
            return isPublic4(b);
        }
        if (a instanceof Inet6Address) {
            int first = b[0] & 0xff;
            int second = b[1] & 0xff;
            if ((first & 0xfe) == 0xfc) {
                return false; // fc00::/7, unique local
            }
            if (first == 0x20 && second == 0x01 && b[2] == 0 && b[3] == 0) {
                return false; // 2001::/32, Teredo (carries an IPv4 address)
            }
            if (first == 0x20 && second == 0x01 && (b[2] & 0xff) == 0x0d && (b[3] & 0xff) == 0xb8) {
                return false; // 2001:db8::/32, documentation
            }
            if (first == 0x20 && second == 0x02) {
                return false; // 2002::/16, 6to4 (carries an IPv4 address)
            }
            boolean zeroPrefix = true;
            for (int i = 0; i < 10; i++) {
                zeroPrefix &= b[i] == 0;
            }
            if (zeroPrefix && (((b[10] & 0xff) == 0xff && (b[11] & 0xff) == 0xff) || (b[10] == 0 && b[11] == 0))) {
                return false; // ::ffff:a.b.c.d (mapped) and ::a.b.c.d (compatible)
            }
            if (first == 0x00 && second == 0x64 && (b[2] & 0xff) == 0xff && (b[3] & 0xff) == 0x9b) {
                return false; // 64:ff9b::/96, NAT64 (carries an IPv4 address)
            }
            return true;
        }
        return false;
    }

    private static boolean isPublic4(byte[] b) {
        int a0 = b[0] & 0xff;
        int a1 = b[1] & 0xff;
        int a2 = b[2] & 0xff;
        return !(a0 == 0                                   // 0.0.0.0/8
                || a0 == 10                                 // private
                || a0 == 127                                // loopback
                || (a0 == 100 && a1 >= 64 && a1 <= 127)     // 100.64.0.0/10, carrier-grade NAT
                || (a0 == 169 && a1 == 254)                 // link-local, cloud metadata
                || (a0 == 172 && a1 >= 16 && a1 <= 31)      // private
                || (a0 == 192 && a1 == 0 && a2 == 0)        // 192.0.0.0/24, IETF protocol assignments
                || (a0 == 192 && a1 == 0 && a2 == 2)        // documentation
                || (a0 == 192 && a1 == 88 && a2 == 99)      // 6to4 relay
                || (a0 == 192 && a1 == 168)                 // private
                || (a0 == 198 && (a1 == 18 || a1 == 19))    // benchmarking
                || (a0 == 198 && a1 == 51 && a2 == 100)     // documentation
                || (a0 == 203 && a1 == 0 && a2 == 113)      // documentation
                || a0 >= 224);                              // multicast, reserved, broadcast
    }
}
