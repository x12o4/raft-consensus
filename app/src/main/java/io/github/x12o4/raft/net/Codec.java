package io.github.x12o4.raft.net;

import io.github.x12o4.raft.core.LogEntry;
import io.github.x12o4.raft.rpc.AppendEntriesRequest;
import io.github.x12o4.raft.rpc.AppendEntriesResponse;
import io.github.x12o4.raft.rpc.RequestVoteRequest;
import io.github.x12o4.raft.rpc.RequestVoteResponse;
import io.github.x12o4.raft.rpc.ClientRequest;
import io.github.x12o4.raft.rpc.ClientResponse;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;

public final class Codec {

    private static final byte REQUEST_VOTE = 1;
    private static final byte REQUEST_VOTE_RESPONSE = 2;
    private static final byte APPEND_ENTRIES = 3;
    private static final byte APPEND_ENTRIES_RESPONSE = 4;
    private static final int MAX_FRAME_BYTES = 16 * 1024 * 1024;

    private Codec() {
    }

    public static byte[] encode(Object message) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            switch (message) {
                case RequestVoteRequest m -> {
                    out.writeByte(REQUEST_VOTE);
                    out.writeInt(m.term());
                    out.writeUTF(m.candidateId());
                    out.writeInt(m.lastLogIndex());
                    out.writeInt(m.lastLogTerm());
                }
                case RequestVoteResponse m -> {
                    out.writeByte(REQUEST_VOTE_RESPONSE);
                    out.writeInt(m.term());
                    out.writeBoolean(m.voteGranted());
                }
                case AppendEntriesRequest m -> {
                    out.writeByte(APPEND_ENTRIES);
                    out.writeInt(m.term());
                    out.writeUTF(m.leaderId());
                    out.writeInt(m.prevLogIndex());
                    out.writeInt(m.prevLogTerm());
                    out.writeInt(m.entries().size());
                    for (var entry : m.entries()) {
                        out.writeInt(entry.term());
                        out.writeUTF(entry.command());
                    }
                    out.writeInt(m.leaderCommit());
                }
                case AppendEntriesResponse m -> {
                    out.writeByte(APPEND_ENTRIES_RESPONSE);
                    out.writeInt(m.term());
                    out.writeBoolean(m.success());
                    out.writeInt(m.matchIndex());
                }
                case ClientRequest m -> {
                    out.writeByte(5);
                    out.writeUTF(m.command());
                }
                case ClientResponse m -> {
                    out.writeByte(6);
                    out.writeByte(m.status().ordinal());   // OK=0, NOT_LEADER=1, ERROR=2
                    out.writeUTF(m.result());              // never null 
                    out.writeBoolean(m.leaderHint() != null);
                    if (m.leaderHint() != null) {
                        out.writeUTF(m.leaderHint());
                }
}
                default -> throw new IllegalArgumentException("unknown message: " + message);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return bytes.toByteArray();
    }

    public static Object decode(byte[] body) throws IOException {
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(body));
        byte type = in.readByte();
        Object message = switch (type) {
            case REQUEST_VOTE -> {
                int term = in.readInt();
                String candidateId = in.readUTF();
                int lastLogIndex = in.readInt();
                int lastLogTerm = in.readInt();
                yield new RequestVoteRequest(term, candidateId, lastLogIndex, lastLogTerm);
            }
            case REQUEST_VOTE_RESPONSE -> {
                int term = in.readInt();
                boolean voteGranted = in.readBoolean();
                yield new RequestVoteResponse(term, voteGranted);
            }
            case APPEND_ENTRIES -> {
                int term = in.readInt();
                String leaderId = in.readUTF();
                int prevLogIndex = in.readInt();
                int prevLogTerm = in.readInt();
                int count = in.readInt();
                if (count < 0 || count > in.available() / 6) { 
                    throw new IOException("bad entry count " + count);
                }
                List<LogEntry> entries = new ArrayList<>();
                for (int i = 0; i < count; i++) {
                    int entryTerm = in.readInt();
                    String command = in.readUTF();
                    entries.add(new LogEntry(entryTerm, command));
                }
                int leaderCommit = in.readInt();
                yield new AppendEntriesRequest(term, leaderId, prevLogIndex, prevLogTerm, entries, leaderCommit);
            }
            case APPEND_ENTRIES_RESPONSE -> {
                int term = in.readInt();
                boolean success = in.readBoolean();
                int matchIndex = in.readInt();
                yield new AppendEntriesResponse(term, success, matchIndex);
            }
            case 5 -> {
                String command = in.readUTF();
                try {
                    yield new ClientRequest(command);
                } catch (IllegalArgumentException e) {
                    throw new IOException("invalid client request", e);
                }
            }   
            case 6 -> {
                int statusByte = in.readByte();
                if(statusByte < 0 || statusByte >= ClientResponse.Status.values().length) {
                    throw new IOException("bad status byte " + statusByte);
                }

                ClientResponse.Status status = ClientResponse.Status.values()[statusByte];
                String result = in.readUTF();
                String hint = null;
               
                boolean hasHint = in.readBoolean();
                if (hasHint) {
                    hint = in.readUTF();
                }
                yield new ClientResponse(status, result, hint);
            }
            default -> throw new IOException("unknown message type " + type);
        };
        if (in.available() != 0) {
            throw new IOException("trailing bytes in frame");
        }
        return message;
    }

    public static void writeFrame(DataOutputStream out, Object message) throws IOException {
        byte[] body = encode(message);
        out.writeInt(body.length);
        out.write(body);
        out.flush();
    }

    public static Object readFrame(DataInputStream in) throws IOException {
        int length = in.readInt();
        if (length <= 0 || length > MAX_FRAME_BYTES) {
            throw new IOException("bad frame length " + length);
        }
        byte[] body = new byte[length];
        in.readFully(body);
        return decode(body);
    }
}
