package dev.walstream.pgwire;

/** How a connection uses TLS, after libpq's and pgjdbc's {@code sslmode}. */
public enum TlsMode {

    /** Never: the connection is not encrypted. */
    DISABLE(false, false, false, false),
    /** When the server accepts it, without checking its certificate; otherwise unencrypted. */
    PREFER(true, false, false, false),
    /** Always, without checking the server's certificate: anyone on the path can pose as it. */
    REQUIRE(true, true, false, false),
    /** Always, with a certificate signed by a trusted authority, for any name. */
    VERIFY_CA(true, true, true, false),
    /** Always, with a certificate signed by a trusted authority for the host connected to. */
    VERIFY_FULL(true, true, true, true);

    private final boolean attempted;
    private final boolean required;
    private final boolean verifiesCertificate;
    private final boolean verifiesHostName;

    TlsMode(boolean attempted, boolean required, boolean verifiesCertificate, boolean verifiesHostName) {
        this.attempted = attempted;
        this.required = required;
        this.verifiesCertificate = verifiesCertificate;
        this.verifiesHostName = verifiesHostName;
    }

    /** Whether the client asks the server for TLS. */
    public boolean attempted() {
        return attempted;
    }

    /** Whether a server that refuses TLS is refused. */
    public boolean required() {
        return required;
    }

    /** Whether the server's certificate must chain to a trusted root certificate. */
    public boolean verifiesCertificate() {
        return verifiesCertificate;
    }

    /** Whether the server's certificate must name the host connected to. */
    public boolean verifiesHostName() {
        return verifiesHostName;
    }
}
