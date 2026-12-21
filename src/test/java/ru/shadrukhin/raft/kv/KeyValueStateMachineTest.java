package ru.shadrukhin.raft.kv;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EmptySource;
import org.junit.jupiter.params.provider.ValueSource;
import ru.shadrukhin.raft.kv.Command.Delete;
import ru.shadrukhin.raft.kv.Command.NoOp;
import ru.shadrukhin.raft.kv.Command.Put;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class KeyValueStateMachineTest {
    private final KeyValueStateMachine machine = new KeyValueStateMachine();

    @Test
    void putStoresValue() {
        machine.apply(new Put("city", "Санкт-Петербург"));

        assertEquals(Optional.of("Санкт-Петербург"), machine.get("city"));
    }

    @Test
    void putOverwritesExistingValue() {
        machine.apply(new Put("a", "1"));
        machine.apply(new Put("a", "2"));

        assertEquals(Optional.of("2"), machine.get("a"));
    }

    @Test
    void emptyValueIsDistinctFromMissingKey() {
        machine.apply(new Put("a", ""));

        assertEquals(Optional.of(""), machine.get("a"));
    }

    @Test
    void deleteRemovesOnlyRequestedKey() {
        machine.apply(new Put("a", "1"));
        machine.apply(new Put("b", "2"));
        machine.apply(new Delete("a"));

        assertEquals(Optional.empty(), machine.get("a"));
        assertEquals(Map.of("b", "2"), machine.snapshot());
    }

    @Test
    void deletingMissingKeyLeavesStateUnchanged() {
        machine.apply(new Put("a", "1"));
        machine.apply(new Delete("missing"));

        assertEquals(Map.of("a", "1"), machine.snapshot());
    }

    @Test
    void readingMissingKeyReturnsEmptyWithoutCreatingEntry() {
        assertEquals(Optional.empty(), machine.get("missing"));
        assertEquals(Map.of(), machine.snapshot());
    }

    @Test
    void noOpPreservesState() {
        machine.apply(new Put("a", "1"));
        machine.apply(new NoOp());

        assertEquals(Map.of("a", "1"), machine.snapshot());
    }

    @Test
    void commandsTakeEffectInSubmissionOrder() {
        machine.apply(new Put("a", "1"));
        machine.apply(new Put("b", "2"));
        machine.apply(new Delete("a"));
        assertEquals(Map.of("b", "2"), machine.snapshot());

        machine.apply(new NoOp());
        machine.apply(new Put("a", "3"));
        machine.apply(new Put("b", "4"));
        assertEquals(Map.of("a", "3", "b", "4"), machine.snapshot());
    }

    @Test
    void replayProducesIdenticalStateAtEveryStep() {
        var replica = new KeyValueStateMachine();
        List<Command> commands = List.of(
                new Put("a", "1"), new Put("b", "2"), new NoOp(),
                new Put("a", "3"), new Delete("b"), new Delete("b"));

        for (Command command : commands) {
            machine.apply(command);
            replica.apply(command);
            assertEquals(machine.snapshot(), replica.snapshot());
        }
    }

    @Test
    void snapshotIsUnaffectedByLaterChanges() {
        machine.apply(new Put("a", "1"));
        var snapshot = machine.snapshot();

        machine.apply(new Delete("a"));
        machine.apply(new Put("b", "2"));

        assertEquals(Map.of("a", "1"), snapshot);
        assertEquals(Map.of("b", "2"), machine.snapshot());
    }

    @Test
    void snapshotCannotBeUsedToModifyState() {
        machine.apply(new Put("a", "1"));
        var snapshot = machine.snapshot();

        assertThrows(UnsupportedOperationException.class, () -> snapshot.put("a", "2"));
        assertEquals(Optional.of("1"), machine.get("a"));
    }

    @ParameterizedTest
    @EmptySource
    @ValueSource(strings = {"   ", "\t\n"})
    void rejectsBlankKeys(String key) {
        assertThrows(IllegalArgumentException.class, () -> new Put(key, "value"));
        assertThrows(IllegalArgumentException.class, () -> new Delete(key));
        assertThrows(IllegalArgumentException.class, () -> machine.get(key));
    }

    @Test
    void rejectsNullKeys() {
        assertThrows(NullPointerException.class, () -> new Put(null, "value"));
        assertThrows(NullPointerException.class, () -> new Delete(null));
        assertThrows(NullPointerException.class, () -> machine.get(null));
    }

    @Test
    void rejectsNullValue() {
        assertThrows(NullPointerException.class, () -> new Put("a", null));
    }

    @Test
    void rejectsNullCommandWithoutChangingState() {
        machine.apply(new Put("a", "1"));

        assertThrows(NullPointerException.class, () -> machine.apply(null));
        assertEquals(Map.of("a", "1"), machine.snapshot());
    }
}
