package dev.walstream.cli;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import org.junit.jupiter.api.Test;

class RunCommandTest {

    @Test
    void describesALoopbackAddressAsAUrl() throws UnknownHostException {
        InetSocketAddress address = new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 8090);

        assertThat(RunCommand.describe(address)).isEqualTo("http://127.0.0.1:8090");
    }

    @Test
    void bracketsAnIpv6Host() throws UnknownHostException {
        InetSocketAddress address = new InetSocketAddress(InetAddress.getByName("::1"), 8090);

        assertThat(RunCommand.describe(address)).startsWith("http://[").endsWith("]:8090");
    }

    @Test
    void describesTheWildcardAddressAsEveryInterface() throws UnknownHostException {
        InetSocketAddress address = new InetSocketAddress(InetAddress.getByName("0.0.0.0"), 8090);

        assertThat(RunCommand.describe(address)).isEqualTo("port 8090 on every interface");
    }
}
