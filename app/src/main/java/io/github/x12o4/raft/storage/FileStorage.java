package io.github.x12o4.raft.storage;

import io.github.x12o4.raft.core.LogEntry;

import java.io.*;
import java.nio.file.*;
import java.util.ArrayList;
import java.util.List;

public class FileStorage implements Storage {

    private static final int FORMAT_VERSION = 1;
    private final Path file;

    public FileStorage(Path file) {
        this.file = file;
    }

    @Override
    public PersistentState load() {
        if (!Files.exists(file)) {
            return new PersistentState(0, null, List.of());   // a node that has never run
        }
        try (DataInputStream in = new DataInputStream(
                new BufferedInputStream(Files.newInputStream(file)))) {
            int version = in.readInt();
            if(version != FORMAT_VERSION) throw new IOException("unknown format " + version);
            int term = in.readInt();
            String votedFor = in.readBoolean() ? in.readUTF() : null;
            int count = in.readInt();
            List<LogEntry> log = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                int entryTerm = in.readInt();
                String command = in.readUTF();
                log.add(new LogEntry(entryTerm, command));
            }
            return new PersistentState(term, votedFor, log);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public void save(PersistentState state) {
        Path tmp = file.resolveSibling(file.getFileName() + ".tmp");
        try {
            try (FileOutputStream fos = new FileOutputStream(tmp.toFile());
                 DataOutputStream out = new DataOutputStream(new BufferedOutputStream(fos))) {
                out.writeInt(FORMAT_VERSION);
                out.writeInt(state.currentTerm());
                if (state.votedFor() != null) {
                    out.writeBoolean(true);
                    out.writeUTF(state.votedFor());
                } else {
                    out.writeBoolean(false);
                }
                out.writeInt(state.log().size());
                for (LogEntry entry : state.log()) {
                    out.writeInt(entry.term());
                    out.writeUTF(entry.command());
                }
                out.flush();    // force the bytes to disk before renaming by pushing Java buffers to the OS
                fos.getFD().sync();     // push OS buffers to disk

            }
            Files.move(tmp, file, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}