package ru.shadrukhin.raft.kv;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;

import java.util.Objects;

@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(value = Command.Put.class, name = "PUT"),
        @JsonSubTypes.Type(value = Command.Delete.class, name = "DELETE"),
        @JsonSubTypes.Type(value = Command.NoOp.class, name = "NO_OP")
})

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
