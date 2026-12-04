package dev.walstream.pgwire;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.HexFormat;

/**
 * PostgreSQL's MD5 password exchange: {@code "md5" + md5(md5(password + user) + salt)}, in hex.
 * Kept for servers that still store MD5 passwords; SCRAM-SHA-256 is the default since PostgreSQL 14.
 */
final class Md5Password {

    private Md5Password() {}

    static String answer(String user, String password, byte[] salt) {
        String inner = hex(md5(password.getBytes(StandardCharsets.UTF_8), user.getBytes(StandardCharsets.UTF_8)));
        return "md5" + hex(md5(inner.getBytes(StandardCharsets.US_ASCII), salt));
    }

    private static byte[] md5(byte[] first, byte[] second) {
        try {
            MessageDigest digest = MessageDigest.getInstance("MD5");
            digest.update(first);
            digest.update(second);
            return digest.digest();
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("MD5 is part of every JDK", e);
        }
    }

    private static String hex(byte[] bytes) {
        return HexFormat.of().formatHex(bytes);
    }
}
