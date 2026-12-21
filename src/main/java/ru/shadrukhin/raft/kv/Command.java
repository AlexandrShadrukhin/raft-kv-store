package ru.shadrukhin.raft.kv;

import java.util.Objects;

public sealed interface Command {
    record Put(String key, String value) implements Command {
        public Put {
            validateKey(key);
            Objects.requireNonNull(value, "value");
        }
    }

    record Delete(String key) implements Command {
        public Delete {
            validateKey(key);
        }
    }

    record NoOp() implements Command {}

    static void validateKey(String key) {
        if (Objects.requireNonNull(key, "key").isBlank()) {
            throw new IllegalArgumentException("Key must not be blank");
        }
    }
}
