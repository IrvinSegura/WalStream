package dev.walstream.pgwire;

import io.netty.channel.Channel;
import java.nio.ByteBuffer;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

/**
 * Answers the server's authentication requests ({@code R} messages) during the startup, and
 * decides whether to trust the server's word that authentication succeeded.
 *
 * <p>A password goes in clear text only over TLS that verified the server: over unverified TLS, a
 * man in the middle could ask for it. A server may run one SCRAM exchange, and once it starts one
 * it must finish it, proving it knows the password, before it may say authentication succeeded.
 * A method {@link ConnectionSettings#allowedMethods()} leaves out is refused before answering,
 * as pgjdbc refuses it with {@code requireAuth}.
 */
final class Authenticator {

    private static final int AUTHENTICATION_OK = 0;
    private static final int AUTHENTICATION_CLEARTEXT = 3;
    private static final int AUTHENTICATION_MD5 = 5;
    private static final int AUTHENTICATION_SASL = 10;
    private static final int AUTHENTICATION_SASL_CONTINUE = 11;
    private static final int AUTHENTICATION_SASL_FINAL = 12;
    private static final int MD5_SALT_BYTES = 4;

    private enum Scram { NONE, STARTED, CONTINUED, VERIFIED }

    private final Channel channel;
    private final ConnectionSettings settings;
    private final boolean verifiedTls;
    private ScramSha256 scram;
    private Scram scramState = Scram.NONE;
    // Whether the server asked for a password in any form before saying authentication succeeded.
    private boolean challenged;
    private boolean authenticated;

    /**
     * @param verifiedTls whether the connection is encrypted with TLS that checked the server's
     *     certificate
     */
    Authenticator(Channel channel, ConnectionSettings settings, boolean verifiedTls) {
        this.channel = channel;
        this.settings = settings;
        this.verifiedTls = verifiedTls;
    }

    /** Whether the server said authentication succeeded, and could be believed. */
    boolean authenticated() {
        return authenticated;
    }

    /** Answers one authentication request, the body of an {@code R} message. */
    void answer(ByteBuffer body) throws SQLException {
        int request = body.getInt();
        switch (request) {
            case AUTHENTICATION_OK -> {
                if (!challenged) {
                    requireAllowed(AuthenticationMethod.NONE, "no authentication at all");
                }
                if (scramState != Scram.NONE && scramState != Scram.VERIFIED) {
                    throw Failures.authentication("The server accepted the connection without proving"
                            + " it knows the password; refusing");
                }
                authenticated = true;
            }
            case AUTHENTICATION_CLEARTEXT -> {
                requireAllowed(AuthenticationMethod.PASSWORD, "the password in clear text");
                challenged = true;
                if (!verifiedTls) {
                    throw Failures.authentication("The server asks for the password in clear text over a"
                            + " connection without TLS that verifies the server; refusing. Use scram-sha-256 in"
                            + " pg_hba.conf, or sslmode=verify-ca or verify-full");
                }
                channel.writeAndFlush(FrontendMessages.password(settings.password()));
            }
            case AUTHENTICATION_MD5 -> {
                requireAllowed(AuthenticationMethod.MD5, "an MD5 hash of the password");
                challenged = true;
                byte[] salt = new byte[MD5_SALT_BYTES];
                body.get(salt);
                channel.writeAndFlush(FrontendMessages.password(
                        Md5Password.answer(settings.user(), settings.password(), salt)));
            }
            case AUTHENTICATION_SASL -> startScram(body);
            case AUTHENTICATION_SASL_CONTINUE -> {
                expectScram(Scram.STARTED, "SASL continue");
                // Hashes the password as many times as the server says: once per connection.
                channel.writeAndFlush(FrontendMessages.saslResponse(scram.clientFinalMessage(rest(body))));
                scramState = Scram.CONTINUED;
            }
            case AUTHENTICATION_SASL_FINAL -> {
                expectScram(Scram.CONTINUED, "SASL final");
                scram.verifyServerFinal(rest(body));
                scramState = Scram.VERIFIED;
            }
            default -> throw Failures.authentication("The server asks for authentication method " + request
                    + ", which WalStream's own client does not support (only SCRAM-SHA-256, MD5, and a password"
                    + " over verified TLS); use the pgjdbc client");
        }
    }

    private void startScram(ByteBuffer body) throws SQLException {
        expectScram(Scram.NONE, "A second SASL exchange");
        requireAllowed(AuthenticationMethod.SCRAM_SHA_256, "SCRAM-SHA-256");
        challenged = true;
        List<String> mechanisms = new ArrayList<>();
        for (String mechanism = BackendMessage.cString(body); !mechanism.isEmpty();
                mechanism = BackendMessage.cString(body)) {
            mechanisms.add(mechanism);
        }
        if (!mechanisms.contains(ScramSha256.MECHANISM)) {
            throw Failures.authentication("The server offers SASL mechanisms " + mechanisms + ", without "
                    + ScramSha256.MECHANISM);
        }
        scram = new ScramSha256(settings.password());
        channel.writeAndFlush(FrontendMessages.saslInitialResponse(ScramSha256.MECHANISM, scram.clientFirstMessage()));
        scramState = Scram.STARTED;
    }

    private void requireAllowed(AuthenticationMethod method, String what) throws SQLException {
        if (!settings.allowedMethods().contains(method)) {
            throw Failures.authentication("The server asks for " + what + ", which requireAuth in the JDBC URL"
                    + " does not allow; refusing");
        }
    }

    private void expectScram(Scram expected, String what) throws SQLException {
        if (scramState != expected) {
            throw Failures.protocol(what + " when the SCRAM exchange is " + scramState);
        }
    }

    private static byte[] rest(ByteBuffer buffer) {
        byte[] rest = new byte[buffer.remaining()];
        buffer.get(rest);
        return rest;
    }
}
