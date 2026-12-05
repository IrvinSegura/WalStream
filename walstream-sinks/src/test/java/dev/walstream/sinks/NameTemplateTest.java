package dev.walstream.sinks;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.event.SourceInfo;
import dev.walstream.core.schema.TableId;
import org.junit.jupiter.api.Test;

class NameTemplateTest {

    private static final NameTemplate DASHED = new NameTemplate("cdc.{db}.{schema}.{table}",
            NameTemplate::isWordCharacter, '-');

    @Test
    void fillsEveryPlaceholderWithItsEscapedName() {
        assertThat(DASHED.fill(event(new TableId("a.b", "c-d")))).isEqualTo("cdc.db.a-2Eb.c-2Dd");
        assertThat(DASHED.fill(event(new TableId("public", "café")))).isEqualTo("cdc.db.public.caf-C3-A9");
    }

    @Test
    void namesThatLookAlikeStayApart() {
        // "a.b"+"c" and "a"+"b.c" would both be "a.b.c" without escaping.
        assertThat(DASHED.fill(event(new TableId("a.b", "c")))).isNotEqualTo(DASHED.fill(event(new TableId("a", "b.c"))));
        // The escape character is escaped too, so "x-2E" cannot pass for an escaped "x.".
        assertThat(DASHED.fill(event(new TableId("s", "x-2E")))).isNotEqualTo(DASHED.fill(event(new TableId("s", "x."))));
    }

    @Test
    void aNameThatContainsAPlaceholderIsNotFilledAgain() {
        NameTemplate template = new NameTemplate("{schema}.{table}", b -> NameTemplate.isWordCharacter(b)
                || b == '{' || b == '}', '%');

        assertThat(template.fill(event(new TableId("{table}", "t")))).isEqualTo("{table}.t");
    }

    @Test
    void validatesWithASampleName() {
        assertThat(DASHED.withEveryPlaceholderAs("x")).isEqualTo("cdc.x.x.x");
        assertThat(new NameTemplate("{table}", NameTemplate::isWordCharacter, '-').withEveryPlaceholderAs("$1"))
                .isEqualTo("$1");
    }

    @Test
    void refusesAnEscapeCharacterItWouldKeep() {
        assertThatIllegalArgumentException().isThrownBy(() -> new NameTemplate("{table}",
                NameTemplate::isWordCharacter, '_'));
    }

    private static ChangeEvent event(TableId table) {
        ChangeEvent insert = TestEvents.insert(7, 0, 1);
        SourceInfo source = insert.source();
        return new ChangeEvent(insert.id(), insert.operation(), new SourceInfo(source.database(), table,
                source.commitLsn(), source.xid(), source.commitTime(), false), insert.key(), insert.before(),
                insert.after(), insert.schemaVersion());
    }
}
