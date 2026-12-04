package dev.walstream.pgwire;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslHandler;
import java.nio.channels.ClosedChannelException;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import javax.net.ssl.SSLException;

/**
 * Reads the server's one-byte answer to the TLS request, before any message is framed. On
 * {@code S} it puts TLS in front of the pipeline and completes once the handshake has; on
 * {@code N} it completes at once, unless the mode requires TLS. Either way it then leaves the
 * pipeline.
 *
 * <p>Nothing may follow the answer before the handshake: bytes that did were not sent through
 * TLS, so someone on the network may have injected them (CVE-2021-23222). They fail the
 * connection.
 */
final class TlsNegotiator extends ByteToMessageDecoder {

    private final SslContext context;
    private final ConnectionSettings.Endpoint endpoint;
    private final TlsMode mode;
    private final CompletableFuture<Boolean> encrypted = new CompletableFuture<>();

    TlsNegotiator(SslContext context, ConnectionSettings.Endpoint endpoint, TlsMode mode) {
        this.context = context;
        this.endpoint = endpoint;
        this.mode = mode;
    }

    /** Completes with whether the connection is encrypted, or fails as the connection does. */
    CompletableFuture<Boolean> encrypted() {
        return encrypted;
    }

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) {
        byte answer = in.readByte();
        if (in.isReadable()) {
            fail(ctx, new SSLException("The server sent more than its answer to the TLS request; refusing, since"
                    + " someone on the network may have injected it"));
            return;
        }
        switch (answer) {
            case 'S' -> {
                SslHandler tls = context.newHandler(ctx.alloc(), endpoint.host(), endpoint.port());
                tls.handshakeFuture().addListener(handshake -> {
                    if (handshake.isSuccess()) {
                        encrypted.complete(true);
                    } else {
                        encrypted.completeExceptionally(handshake.cause());
                    }
                });
                ctx.pipeline().addFirst("tls", tls);
                ctx.pipeline().remove(this);
            }
            case 'N' -> {
                if (mode.required()) {
                    fail(ctx, new SSLException("The server does not accept TLS, which sslmode="
                            + mode.name().toLowerCase(Locale.ROOT).replace('_', '-') + " requires"));
                } else {
                    ctx.pipeline().remove(this);
                    encrypted.complete(false);
                }
            }
            default -> fail(ctx, new SSLException("The server answered the TLS request with neither S nor N"));
        }
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        encrypted.completeExceptionally(new ClosedChannelException());
        super.channelInactive(ctx);
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        fail(ctx, cause);
    }

    private void fail(ChannelHandlerContext ctx, Throwable cause) {
        encrypted.completeExceptionally(cause);
        ctx.close();
    }
}
