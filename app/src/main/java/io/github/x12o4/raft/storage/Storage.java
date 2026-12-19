package io.github.x12o4.raft.storage;

public interface Storage {
    PersistentState load();
    void save(PersistentState state);
}
