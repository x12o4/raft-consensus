package io.github.x12o4.raft.storage;

import java.util.List;

public class InMemoryStorage implements Storage {

    private PersistentState saved = new PersistentState(0, null, List.of());
    @Override
    public PersistentState load() {
        return saved;
    }

    @Override
    public void save(PersistentState state) {
        this.saved = new PersistentState(
            state.currentTerm(),
            state.votedFor(),
            List.copyOf(state.log()));
    }

}
