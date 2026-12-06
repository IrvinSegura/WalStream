package dev.walstream.testkit;

import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.HostConfig;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import java.util.Map;
import org.testcontainers.containers.GenericContainer;

/**
 * Publishes a container's ports on the loopback interface only. Testcontainers publishes them on
 * every interface by default, which puts a test database, with a known user, on the local network
 * for as long as the tests run.
 */
public final class LoopbackPorts {

    private static final String LOOPBACK = "127.0.0.1";

    private LoopbackPorts() {}

    /** Rebinds every port the container publishes to {@code 127.0.0.1}, keeping its random host port. */
    public static <C extends GenericContainer<?>> C bindToLoopback(C container) {
        container.withCreateContainerCmdModifier(command -> {
            HostConfig hostConfig = command.getHostConfig();
            if (hostConfig == null || hostConfig.getPortBindings() == null) {
                return;
            }
            Ports loopback = new Ports();
            for (Map.Entry<ExposedPort, Ports.Binding[]> entry : hostConfig.getPortBindings().getBindings().entrySet()) {
                Ports.Binding[] bindings = entry.getValue() == null ? new Ports.Binding[] {Ports.Binding.empty()}
                        : entry.getValue();
                for (Ports.Binding binding : bindings) {
                    String hostPort = binding == null ? null : binding.getHostPortSpec();
                    loopback.add(new PortBinding(new Ports.Binding(LOOPBACK, hostPort), entry.getKey()));
                }
            }
            hostConfig.withPortBindings(loopback);
            // Otherwise every port the image declares with EXPOSE is published on all interfaces.
            hostConfig.withPublishAllPorts(false);
        });
        return container;
    }
}
