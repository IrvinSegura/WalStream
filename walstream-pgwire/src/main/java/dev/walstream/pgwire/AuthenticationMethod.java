package dev.walstream.pgwire;

/**
 * A way the server may ask the client to prove who it is, as libpq's {@code require_auth} and
 * pgjdbc's {@code requireAuth} name them.
 */
public enum AuthenticationMethod {

    /** No proof at all: the server says authentication succeeded straight away ({@code trust}). */
    NONE,
    /** The password in clear text. */
    PASSWORD,
    /** An MD5 hash of the password and a salt. */
    MD5,
    /** A SCRAM-SHA-256 exchange. */
    SCRAM_SHA_256
}
