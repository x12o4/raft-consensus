package io.github.x12o4.raft.core;

public interface StateMachine {
    String apply(String command);
}
