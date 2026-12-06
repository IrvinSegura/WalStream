package dev.walstream.testkit;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;

class LogicalPostgresContainerTest {

    private static final Path COMPOSE_FILE = Path.of("..", "deploy", "docker-compose.yml");

    @Test
    void testsRunOnTheSamePinnedImageAsTheComposeFile() throws Exception {
        // Dependabot updates the compose file; this catches the copy here falling behind it.
        assertThat(Files.readString(COMPOSE_FILE, StandardCharsets.UTF_8))
                .contains("image: " + LogicalPostgresContainer.IMAGE);
    }
}
