package dev.eventlab;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.UUID;

record EventKey(UUID run, UUID event) {
    static EventKey parse(String key) {
        var parts = key.split("/", -1);
        if (parts.length != 2) throw new IllegalArgumentException("Invalid event key");
        return new EventKey(UUID.fromString(parts[0]), UUID.fromString(parts[1]));
    }

    static byte[] digest(byte[] body) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(body);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    @Override public String toString() { return run + "/" + event; }
}
