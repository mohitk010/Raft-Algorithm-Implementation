package raft;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;

public class MessageType {
    public static final int REQUEST_VOTE = 1;
    public static final int APPEND_ENTRIES = 2;

    public static final int CLIENT_PUT = 3;
    public static final int CLIENT_GET = 4;

    public static final int CLIENT_DUMP =5;
    
}
