package io.github.x12o4.raft.net;

import io.github.x12o4.raft.core.LogEntry;
import io.github.x12o4.raft.rpc.AppendEntriesRequest;
import io.github.x12o4.raft.rpc.AppendEntriesResponse;
import io.github.x12o4.raft.rpc.ClientRequest;
import io.github.x12o4.raft.rpc.ClientResponse;
import io.github.x12o4.raft.rpc.RequestVoteRequest;
import io.github.x12o4.raft.rpc.RequestVoteResponse;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class CodecTest {
    @Test
    void roundTripsEveryMessageType() throws IOException {
        List<Object> messages = List.of(
                new RequestVoteRequest(3, "candidate", 7, 2),
                new RequestVoteResponse(3, true),
                new AppendEntriesRequest(3, "leader", 2, 1,
                        List.of(new LogEntry(2, "SET x 1"), new LogEntry(3, "DEL y")), 5),
                new AppendEntriesResponse(3, false, 4));

        for (Object message : messages) {
            assertEquals(message, Codec.decode(Codec.encode(message)));
        }
    }

    @Test
    void appendEntriesRoundTripsAwkwardCommandText() throws IOException {
        AppendEntriesRequest message = new AppendEntriesRequest(
                4, "leader", 0, 0, List.of(new LogEntry(4, "colon:\ttab\nnewline é")), 0);

        assertEquals(message, Codec.decode(Codec.encode(message)));
    }

    @Test
    void clientRequestRoundTrips() throws IOException {
        ClientRequest request = new ClientRequest("SET key value");

        assertEquals(request, Codec.decode(Codec.encode(request)));
    }

    @Test
    void clientResponsesRoundTripForEveryStatus() throws IOException {
        List<ClientResponse> responses = List.of(
                new ClientResponse(ClientResponse.Status.OK, "result", null),
                new ClientResponse(ClientResponse.Status.NOT_LEADER, "retry", null),
                new ClientResponse(ClientResponse.Status.ERROR, "failed", null));

        for (ClientResponse response : responses) {
            assertEquals(response, Codec.decode(Codec.encode(response)));
        }
    }

    @Test
    void clientResponseRoundTripsLeaderHintAndNullHint() throws IOException {
        ClientResponse withHint = new ClientResponse(ClientResponse.Status.NOT_LEADER, "retry", "node-b");
        ClientResponse withNullHint = new ClientResponse(ClientResponse.Status.OK, "done", null);

        assertEquals(withHint, Codec.decode(Codec.encode(withHint)));
        ClientResponse decodedNullHint = (ClientResponse) Codec.decode(Codec.encode(withNullHint));
        assertEquals(withNullHint, decodedNullHint);
        assertNull(decodedNullHint.leaderHint());
    }

    @Test
    void clientResponseDefaultsNullResultToEmptyString() {
        ClientResponse response = new ClientResponse(ClientResponse.Status.OK, null, null);

        assertEquals("", response.result());
    }

    @Test
    void clientRequestRejectsCommandLongerThanMaximum() {
        String tooLong = "x".repeat(ClientRequest.MAX_COMMAND_CHARS + 1);

        assertThrows(IllegalArgumentException.class, () -> new ClientRequest(tooLong));
    }

    @Test
    void maximumLengthMultibyteClientCommandRoundTrips() throws IOException {
        ClientRequest request = new ClientRequest("€".repeat(ClientRequest.MAX_COMMAND_CHARS));

        assertEquals(request, Codec.decode(Codec.encode(request)));
    }

    @Test
    void oversizedClientCommandInWireFrameThrowsIOException() throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeByte(5);
        out.writeUTF("x".repeat(ClientRequest.MAX_COMMAND_CHARS + 1));

        assertThrows(IOException.class, () -> Codec.decode(bytes.toByteArray()));
    }

    @Test
    void invalidClientResponseStatusThrows() throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeByte(6);
        out.writeByte(99);
        out.writeUTF("x");
        out.writeBoolean(false);

        assertThrows(IOException.class, () -> Codec.decode(bytes.toByteArray()));
    }

    @Test
    void appendEntriesRoundTripsEmptyAndLongEntryLists() throws IOException {
        AppendEntriesRequest empty = new AppendEntriesRequest(1, "leader", 0, 0, List.of(), 0);
        List<LogEntry> entries = new ArrayList<>();
        for (int i = 0; i < 1_000; i++) {
            entries.add(new LogEntry(i, "command-" + i));
        }
        AppendEntriesRequest longList = new AppendEntriesRequest(1, "leader", 0, 0, entries, 0);

        assertEquals(empty, Codec.decode(Codec.encode(empty)));
        assertEquals(longList, Codec.decode(Codec.encode(longList)));
    }

    @Test
    void readsTwoConsecutiveFramesInOrder() throws IOException {
        Object first = new RequestVoteRequest(2, "candidate", 3, 1);
        Object second = new AppendEntriesResponse(2, true, 3);
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);

        Codec.writeFrame(out, first);
        Codec.writeFrame(out, second);

        DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()));
        assertEquals(first, Codec.readFrame(in));
        assertEquals(second, Codec.readFrame(in));
    }

    @Test
    void unknownMessageTypeThrows() {
        assertThrows(IOException.class, () -> Codec.decode(new byte[] {(byte) 99}));
    }

    @Test
    void truncatedEncodedBodyThrows() {
        byte[] body = Codec.encode(new AppendEntriesResponse(1, true, 2));
        byte[] truncated = Arrays.copyOf(body, body.length - 2);

        assertThrows(IOException.class, () -> Codec.decode(truncated));
    }

    @Test
    void trailingBytesInBodyThrow() {
        byte[] body = Codec.encode(new AppendEntriesResponse(1, true, 2));
        byte[] withTrailingByte = Arrays.copyOf(body, body.length + 1);

        assertThrows(IOException.class, () -> Codec.decode(withTrailingByte));
    }

    @Test
    void readFrameThrowsEofExceptionWhenBodyIsTruncated() throws IOException {
        byte[] body = Codec.encode(new AppendEntriesResponse(1, true, 2));
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeInt(body.length);
        out.write(body, 0, body.length - 2);

        DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()));
        assertThrows(EOFException.class, () -> Codec.readFrame(in));
    }

    @Test
    void invalidFrameLengthsThrow() {
        for (int length : List.of(0, -1, Integer.MAX_VALUE)) {
            DataInputStream in = new DataInputStream(
                    new ByteArrayInputStream(ByteBuffer.allocate(Integer.BYTES).putInt(length).array()));

            assertThrows(IOException.class, () -> Codec.readFrame(in));
        }
    }

    @Test
    void negativeEntryCountThrows() throws IOException {
        assertThrows(IOException.class, () -> Codec.decode(appendEntriesBodyWithCount(-1)));
    }

    @Test
    void excessivelyLargeEntryCountThrowsWithoutAllocatingEntries() throws IOException {
        assertThrows(IOException.class, () -> Codec.decode(appendEntriesBodyWithCount(1_000_000)));
    }

    private static byte[] appendEntriesBodyWithCount(int count) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeByte(3);
        out.writeInt(1);
        out.writeUTF("leader");
        out.writeInt(0);
        out.writeInt(0);
        out.writeInt(count);
        return bytes.toByteArray();
    }
}
