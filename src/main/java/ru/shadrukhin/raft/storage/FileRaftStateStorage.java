package ru.shadrukhin.raft.storage;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import java.util.zip.CRC32C;

import static java.nio.file.StandardCopyOption.*;
import static java.nio.file.StandardOpenOption.*;
import static ru.shadrukhin.raft.Json.MAPPER;

public final class FileRaftStateStorage implements RaftStateStorage, AutoCloseable {
    private record Image(int version, String node, Set<String> members, State state) {}

    private final Path directory;
    private final Path file;
    private final String id;
    private final Set<String> members;
    private final FileChannel owner;
    private final FileLock lock;

    public FileRaftStateStorage(Path directory, String id, Set<String> members) throws IOException {
        this.directory = Files.createDirectories(directory);
        this.file = directory.resolve("state.bin");
        this.id = id;
        this.members = Set.copyOf(members);
        owner = FileChannel.open(directory.resolve("owner.lock"), CREATE, WRITE);
        try {
            lock = owner.tryLock();
            if (lock == null) throw new IOException("Data directory in use");
        } catch (Exception e) {
            owner.close();
            throw e;
        }
    }

    private static long checksum(byte[] bytes, int length) {
        CRC32C crc = new CRC32C();
        crc.update(bytes, 0, length);
        return crc.getValue();
    }

    @Override
    public State load() {
        if (!lock.isValid()) throw new IllegalStateException("Storage closed");
        if (Files.notExists(file)) {
            if (!Files.notExists(directory.resolve("initialized"))) {
                throw new IllegalStateException("Missing state.bin");
            }
            State empty = new State(0, null);
            save(empty);
        }
        try {
            byte[] bytes = Files.readAllBytes(file);
            int length = bytes.length - Long.BYTES;
            if (length <= 0 || ByteBuffer.wrap(bytes).getLong(length) != checksum(bytes, length)) {
                throw new IOException("Corrupt state.bin");
            }
            Image image = MAPPER.readValue(bytes, 0, length, Image.class);
            if (image.version != 1 || !id.equals(image.node) || !members.equals(image.members)
                    || image.state == null || image.state.votedFor() != null && !members.contains(image.state.votedFor())) {
                throw new IOException("Wrong state version, identity, membership or vote");
            }
            if (!Files.exists(directory.resolve("initialized"))) {
                Files.createFile(directory.resolve("initialized"));
                syncDirectory();
            }
            return image.state;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public void save(State state) {
        if (!lock.isValid()) throw new IllegalStateException("Storage closed");
        Path temp = directory.resolve("state.tmp");
        try {
            byte[] data = MAPPER.writeValueAsBytes(new Image(1, id, members, state));
            ByteBuffer buffer = ByteBuffer.allocate(data.length + Long.BYTES)
                    .put(data).putLong(checksum(data, data.length)).flip();
            try (var out = FileChannel.open(temp, CREATE, WRITE, TRUNCATE_EXISTING)) {
                while (buffer.hasRemaining()) out.write(buffer);
                out.force(true);
            }
            Files.move(temp, file, ATOMIC_MOVE, REPLACE_EXISTING);
            syncDirectory();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void syncDirectory() throws IOException {
        try (var dir = FileChannel.open(directory, READ)) {
            dir.force(true);
        }
    }

    @Override
    public void close() throws IOException {
        owner.close();
    }
}
