package io.github.x12o4.raft;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class AddressesTest {

    @Test
    void parsesTwoAddressesInInputOrder() {
        Map<String, InetSocketAddress> addresses =
                Addresses.parse("node-a=127.0.0.1:8001, node-b=127.0.0.2:8002");

        assertEquals(2, addresses.size());
        assertEquals(List.of("node-a", "node-b"), new ArrayList<>(addresses.keySet()));
        assertEquals("127.0.0.1", addresses.get("node-a").getHostString());
        assertEquals(8001, addresses.get("node-a").getPort());
        assertEquals("127.0.0.2", addresses.get("node-b").getHostString());
        assertEquals(8002, addresses.get("node-b").getPort());
    }

    @Test
    void parsesSingleAddress() {
        Map<String, InetSocketAddress> addresses = Addresses.parse("node-a=127.0.0.1:8001");

        assertEquals(1, addresses.size());
        assertEquals("127.0.0.1", addresses.get("node-a").getHostString());
        assertEquals(8001, addresses.get("node-a").getPort());
    }

    @Test
    void rejectsEntryMissingEquals() {
        assertThrows(IllegalArgumentException.class,
                () -> Addresses.parse("node-a 127.0.0.1:8001"));
    }

    @Test
    void rejectsNonNumericPort() {
        assertThrows(IllegalArgumentException.class,
                () -> Addresses.parse("node-a=127.0.0.1:abc"));
    }

    @Test
    void rejectsOutOfRangePorts() {
        assertThrows(IllegalArgumentException.class,
                () -> Addresses.parse("node-a=127.0.0.1:0"));
        assertThrows(IllegalArgumentException.class,
                () -> Addresses.parse("node-a=127.0.0.1:70000"));
    }

    @Test
    void rejectsDuplicateIds() {
        assertThrows(IllegalArgumentException.class,
                () -> Addresses.parse("node-a=127.0.0.1:8001,node-a=127.0.0.2:8002"));
    }

    @Test
    void rejectsEmptyText() {
        assertThrows(IllegalArgumentException.class, () -> Addresses.parse(""));
    }

    @Test
    void rejectsInputWithNoAddresses() {
        assertThrows(IllegalArgumentException.class, () -> Addresses.parse(","));
    }
}
