package ru.shadrukhin.raft.kv;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

public final class KeyValueStateMachine {
    private final Map<String, String> state = new HashMap<>();

    /** The caller must submit committed commands sequentially in log order. */
    public synchronized void apply(Command command) {
        switch (Objects.requireNonNull(command, "command")) {
            case Command.Put(var key, var value) -> state.put(key, value);
            case Command.Delete(var key) -> state.remove(key);
            case Command.NoOp() -> {}
        }
    }

    public synchronized Optional<String> get(String key) {
        Command.validateKey(key);
        return Optional.ofNullable(state.get(key));
    }

    public synchronized Map<String, String> snapshot() {
        return Map.copyOf(state);
    }
}
