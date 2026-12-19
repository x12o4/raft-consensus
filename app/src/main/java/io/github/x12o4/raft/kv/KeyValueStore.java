package io.github.x12o4.raft.kv;

import io.github.x12o4.raft.core.StateMachine;

import java.util.HashMap;
import java.util.Map;

public class KeyValueStore implements StateMachine {

    private final Map<String, String> data = new HashMap<>();

    @Override
    public String apply(String command) {
        String[] parts = command.split(" ", 3);
        switch (parts[0]) {
            case "SET":
                if (parts.length != 3)
                    return "ERR usage: SET key value";
                data.put(parts[1], parts[2]);
                return "OK";
            case "DEL":
                if (parts.length != 2)
                    return "ERR usage: DEL key";
                data.remove(parts[1]);
                return "OK";
            case "GET":
                if (parts.length != 2)
                    return "ERR usage: GET key";
                return data.getOrDefault(parts[1], "NOT_FOUND");
            default:
                return "ERR unknown command";
        }
    }
}