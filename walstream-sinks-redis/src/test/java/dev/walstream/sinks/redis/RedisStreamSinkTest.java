package dev.walstream.sinks.redis;

import static dev.walstream.sinks.TestEvents.commitLsn;
import static dev.walstream.sinks.TestEvents.insert;
import static dev.walstream.sinks.TestEvents.TIME;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.SourceInfo;
import dev.walstream.core.schema.TableId;
import io.lettuce.core.RedisBusyException;
import io.lettuce.core.RedisCommandExecutionException;
import io.lettuce.core.RedisLoadingException;
import io.lettuce.core.RedisReadOnlyException;
import java.net.URI;
import java.time.Duration;
import org.junit.jupiter.api.Test;

/** What the sink decides without a Redis server; RedisStreamSinkIT covers the rest. */
class RedisStreamSinkTest {

    @Test
    void fillsTheStreamKeyTemplate() {
        ChangeEvent event = insert(1, 0, 10);

        assertThat(RedisStreamSink.streamKey(RedisStreamSink.DEFAULT_STREAM_KEY, event))
                .isEqualTo("walstream.public.items");
        assertThat(RedisStreamSink.streamKey("cdc:{db}:{table}", event)).isEqualTo("cdc:db:items");
        assertThat(RedisStreamSink.streamKey("all-changes", event)).isEqualTo("all-changes");
    }

    @Test
    void aNameThatLooksLikeAPlaceholderIsNotFilledInAgain() {
        ChangeEvent event = eventOn(new TableId("{table}", "$1 {db}"));

        assertThat(RedisStreamSink.streamKey("cdc.{schema}.{table}", event))
                .isEqualTo("cdc.%7Btable%7D.$1%20%7Bdb%7D");
    }

    @Test
    void namesWithTheSeparatorDoNotShareAStream() {
        String first = RedisStreamSink.streamKey(RedisStreamSink.DEFAULT_STREAM_KEY, eventOn(new TableId("a.b", "c")));
        String second = RedisStreamSink.streamKey(RedisStreamSink.DEFAULT_STREAM_KEY, eventOn(new TableId("a", "b.c")));

        assertThat(first).isEqualTo("walstream.a%2Eb.c").isNotEqualTo(second);
        assertThat(RedisStreamSink.streamKey("{table}", eventOn(new TableId("public", "año"))))
                .isEqualTo("a%C3%B1o");
    }

    @Test
    void errorsThatPassByThemselvesAreTransient() {
        assertThat(RedisStreamSink.isTransient(new RedisLoadingException("LOADING Redis is loading"))).isTrue();
        assertThat(RedisStreamSink.isTransient(new RedisBusyException("BUSY Redis is busy running a script")))
                .isTrue();
        assertThat(RedisStreamSink.isTransient(new RedisReadOnlyException("READONLY You can't write against a replica")))
                .isTrue();
        assertThat(RedisStreamSink.isTransient(new RedisCommandExecutionException("MASTERDOWN Link is down")))
                .isTrue();
        assertThat(RedisStreamSink.isTransient(new RedisCommandExecutionException("OOM command not allowed")))
                .isTrue();
        assertThat(RedisStreamSink.isTransient(new RedisCommandExecutionException("TRYAGAIN Multiple keys")))
                .isTrue();
    }

    @Test
    void errorsAboutTheCommandItselfAreNot() {
        assertThat(RedisStreamSink.isTransient(new RedisCommandExecutionException(
                "WRONGTYPE Operation against a key holding the wrong kind of value"))).isFalse();
        assertThat(RedisStreamSink.isTransient(new RedisCommandExecutionException("ERR syntax error"))).isFalse();
        assertThat(RedisStreamSink.isTransient(new RedisCommandExecutionException((String) null))).isFalse();
    }

    @Test
    void rejectsUrisAndSettingsItCannotUse() {
        Duration timeout = Duration.ofSeconds(1);

        assertThatIllegalArgumentException().isThrownBy(() -> RedisStreamSink.connect("r",
                URI.create("http://localhost:6379"), null, "k", 0, timeout));
        assertThatIllegalArgumentException().isThrownBy(() -> RedisStreamSink.connect("r",
                URI.create("redis://user:pw@localhost:6379"), null, "k", 0, timeout))
                .withMessageContaining("credentials");
        assertThatIllegalArgumentException().isThrownBy(() -> RedisStreamSink.connect("r",
                URI.create("redis://localhost:6379"), null, " ", 0, timeout));
        assertThatIllegalArgumentException().isThrownBy(() -> RedisStreamSink.connect("r",
                URI.create("redis://localhost:6379"), null, "k", -1, timeout));
        assertThatIllegalArgumentException().isThrownBy(() -> RedisStreamSink.connect("r",
                URI.create("redis://localhost:6379"), null, "k", 0, Duration.ZERO));
    }

    private static ChangeEvent eventOn(TableId table) {
        ChangeEvent event = insert(1, 0, 10);
        return new ChangeEvent(event.id(), event.operation(), new SourceInfo("db", table, commitLsn(1), 1, TIME, false),
                event.key(), event.before(), event.after(), event.schemaVersion());
    }
}
