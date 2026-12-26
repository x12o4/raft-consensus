package io.github.x12o4.raft;

import java.net.InetSocketAddress;
import java.util.LinkedHashMap;
import java.util.Map;

public final class Addresses {
    private Addresses() {
    }

    public static Map<String, InetSocketAddress> parse(String text) {
        if (text == null || text.isBlank()) {
            throw new IllegalArgumentException("text cannot be null or blank");
        }
        Map<String, InetSocketAddress> result = new LinkedHashMap<>();
        for (String part : text.split(",")) {
            String trimmed = part.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            int equalsIndex = trimmed.indexOf('=');
            if (equalsIndex == -1) {
                throw new IllegalArgumentException("Invalid format: missing '=' in '" + trimmed + "'");
            }
            String id = trimmed.substring(0, equalsIndex).trim();
            String address = trimmed.substring(equalsIndex + 1).trim();
            if (id.isEmpty()) {
                throw new IllegalArgumentException("Invalid format: empty id in '" + trimmed + "'");
            }
            int colonIndex = address.lastIndexOf(':');
            if (colonIndex == -1) {
                throw new IllegalArgumentException("Invalid format: missing ':' in address '" + address + "'");
            }
            String host = address.substring(0, colonIndex).trim();
            String portText = address.substring(colonIndex + 1).trim();
            if (host.isEmpty()) {
                throw new IllegalArgumentException("Invalid format: empty host in address '" + address + "'");
            }
            int port;
            try {
                port = Integer.parseInt(portText);
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("Invalid port number: '" + portText + "'", e);
            }
            if (port < 1 || port > 65535) {
                throw new IllegalArgumentException("Port number out of range: " + port);
            }
            if (result.containsKey(id)) {
                throw new IllegalArgumentException("Duplicate id: '" + id + "'");
            }
            result.put(id, new InetSocketAddress(host, port));
        }
        if (result.isEmpty()) {
            throw new IllegalArgumentException("no addresses found in '" + text + "'");
        }
        return result;
    }
}