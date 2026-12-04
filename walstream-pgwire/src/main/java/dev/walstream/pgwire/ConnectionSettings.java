package dev.walstream.pgwire;

import java.nio.file.Path;
import java.time.Duration;
import java.util.EnumSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Where and as whom a {@link ReplicationConnection} connects.
 *
 * @param endpoints the servers to try, in order, until one accepts the connection
 * @param database the database to stream from
 * @param user the role, which needs the {@code REPLICATION} attribute
 * @param password the role's password; never printed
 * @param applicationName what the server shows in {@code pg_stat_replication}
 * @param tlsMode whether and how to use TLS
 * @param rootCertificate the PEM file of the authorities to trust; needed when {@code tlsMode}
 *     verifies the certificate
 * @param connectTimeout how long connecting, TLS and authentication may take, for each server
 * @param allowedMethods the authentication methods the server may ask for; a connection whose
 *     server asks for another one is refused
 */
public record ConnectionSettings(List<Endpoint> endpoints, String database, String user, String password,
        String applicationName, TlsMode tlsMode, Optional<Path> rootCertificate, Duration connectTimeout,
        Set<AuthenticationMethod> allowedMethods) {

    public ConnectionSettings {
        endpoints = List.copyOf(endpoints);
        if (endpoints.isEmpty()) {
            throw new IllegalArgumentException("Name at least one server");
        }
        Objects.requireNonNull(database, "database");
        Objects.requireNonNull(user, "user");
        Objects.requireNonNull(password, "password");
        Objects.requireNonNull(applicationName, "applicationName");
        Objects.requireNonNull(tlsMode, "tlsMode");
        Objects.requireNonNull(rootCertificate, "rootCertificate");
        Objects.requireNonNull(connectTimeout, "connectTimeout");
        if (tlsMode.verifiesCertificate() && rootCertificate.isEmpty()) {
            throw new IllegalArgumentException("TLS mode " + tlsMode + " needs the root certificate file to trust");
        }
        if (connectTimeout.isNegative() || connectTimeout.isZero()) {
            throw new IllegalArgumentException("The connect timeout must be positive, got " + connectTimeout);
        }
        allowedMethods = Set.copyOf(allowedMethods);
    }

    /** Settings that allow every authentication method the client supports. */
    public ConnectionSettings(List<Endpoint> endpoints, String database, String user, String password,
            String applicationName, TlsMode tlsMode, Optional<Path> rootCertificate, Duration connectTimeout) {
        this(endpoints, database, user, password, applicationName, tlsMode, rootCertificate, connectTimeout,
                EnumSet.allOf(AuthenticationMethod.class));
    }

    /** Leaves the password out. */
    @Override
    public String toString() {
        return "ConnectionSettings[endpoints=" + endpoints + ", database=" + database + ", user=" + user
                + ", applicationName=" + applicationName + ", tlsMode=" + tlsMode + ", rootCertificate="
                + rootCertificate + ", connectTimeout=" + connectTimeout + ", allowedMethods=" + allowedMethods
                + "]";
    }

    /**
     * A server's host and port.
     *
     * @param host a name or an IP address
     * @param port from 1 to 65535
     */
    public record Endpoint(String host, int port) {

        public Endpoint {
            Objects.requireNonNull(host, "host");
            if (host.isBlank()) {
                throw new IllegalArgumentException("A host must not be blank");
            }
            if (port < 1 || port > 65_535) {
                throw new IllegalArgumentException("A port is from 1 to 65535, got " + port);
            }
        }

        @Override
        public String toString() {
            return host.indexOf(':') >= 0 ? "[" + host + "]:" + port : host + ":" + port;
        }
    }
}
