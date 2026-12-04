
package raft;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public class TcpTransport implements Transport {

    private static final int CONNECT_TIMEOUT_MS = 50;
    private static final int READ_TIMEOUT_MS = 100;

    private final Map<Integer, InetSocketAddress> peers;

    // Receiving-side fields
    private volatile Node node;
    private ServerSocket serverSocket;
    private ExecutorService threadPool;
    private Thread listenerThread;

    public TcpTransport(Map<Integer, InetSocketAddress> peers) {
        this.peers = new HashMap<>(peers);
    }


    public RequestVoteReply sendRequestVote(
            int peerId, RequestVoteArgs args) {

        InetSocketAddress address = peers.get(peerId);

        if (address == null) {
            return null;
        }

        try (Socket socket = new Socket()) {

            socket.connect(address, CONNECT_TIMEOUT_MS);
            socket.setSoTimeout(READ_TIMEOUT_MS);

            socket.setTcpNoDelay(true);
            DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
            DataInputStream in  = new DataInputStream(new BufferedInputStream(socket.getInputStream()));

            out.writeInt(MessageType.REQUEST_VOTE);
            args.write(out);
            out.flush();



            return RequestVoteReply.read(in);

        } catch (IOException e) {
            return null;
        }
    }

    public AppendEntriesReply sendAppendEntries(
            int peerId, AppendEntriesArgs args) {

        InetSocketAddress address = peers.get(peerId);

        if (address == null) {
            return null;
        }

        try (Socket socket = new Socket()) {

            socket.connect(address, CONNECT_TIMEOUT_MS);
            socket.setSoTimeout(READ_TIMEOUT_MS);

            socket.setTcpNoDelay(true);
            DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
            DataInputStream in  = new DataInputStream(new BufferedInputStream(socket.getInputStream()));

            out.writeInt(MessageType.APPEND_ENTRIES);
            args.write(out);
            out.flush();

            return AppendEntriesReply.read(in);

        } catch (IOException e) {
            return null;
        }
    }


    // STEP 1: Give this transport its Node
    public void setNode(Node node) {
        this.node = node;
    }

    // STEP 2: Start listening for connections
    public void startServer(int port) throws IOException {

        serverSocket = new ServerSocket(port);

        // Create a pool for handling incoming connections
        threadPool = Executors.newCachedThreadPool();

        // Dedicated listener thread
        listenerThread = new Thread(() -> {

            while (!serverSocket.isClosed()) {

                try {
                    // Wait for an incoming connection
                    Socket socket = serverSocket.accept();

                    // Delegate connection handling to the pool
                    threadPool.submit(() -> {
                        try {
                            handleConnection(socket);
                        } catch (Exception e) {
                            e.printStackTrace();
                        }
                    });

                } catch (IOException e) {

                    // ServerSocket.close() causes accept() to throw
                    if (serverSocket.isClosed()) {
                        break;
                    }
                }
            }

        });

        listenerThread.setName("Raft-Listener-" + port);
        listenerThread.setDaemon(true);
        listenerThread.start();
    }

    // STEP 3: Handle an individual incoming connection
    private void handleConnection(Socket socket) throws Exception  {

        try (Socket clientSocket = socket) {

            clientSocket.setSoTimeout(READ_TIMEOUT_MS);

            socket.setTcpNoDelay(true);
            DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
            DataInputStream in  = new DataInputStream(new BufferedInputStream(socket.getInputStream()));

            // Read the message type
            int messageType = in.readInt();

            switch (messageType) {

                case MessageType.REQUEST_VOTE: {

                    RequestVoteArgs args = RequestVoteArgs.read(in);

                    RequestVoteReply reply =
                            node.handleRequestVote(args);

                    reply.write(out);

                    break;
                }

                case MessageType.APPEND_ENTRIES: {

                    AppendEntriesArgs args = AppendEntriesArgs.read(in);

                    AppendEntriesReply reply =
                            node.handleAppendEntries(args);

                    reply.write(out);

                    break;
                }

                case MessageType.CLIENT_PUT: {
                    String key = in.readUTF();
                    String value = in.readUTF();

                    try{
                        boolean success = node.submitPut(key, value).get(2, TimeUnit.SECONDS);

                    if(success){
                        out.writeInt(0);
                    }
                    else{
                        out.writeInt(1);
                        out.writeInt(node.getLeaderId());
                    }
                }
                catch (InterruptedException e){
                    out.writeInt(2); // failed case as discussed
                }
                catch (Exception e){
                    out.writeInt(2);
                }
                break;

                }

                case MessageType.CLIENT_GET: {
                    String key = in.readUTF();
                    CompletableFuture<String> result = node.submitGet(key);

                    if(result == null){
                        out.writeInt(1);
                        out.writeInt(node.getLeaderId());
                    }
                    else{
                        try{
                            String value = result.get(2, TimeUnit.SECONDS);
                            out.writeInt(0); //status 0
                            boolean found = (value != null);
                            out.writeBoolean(found);
                            if(found){
                                out.writeUTF(value);
                            }
                        }
                        catch(Exception e){
                            out.writeInt(2);
                        }
                    }
                    break;
                }
                case MessageType.CLIENT_DUMP: {
                node.dumpStore();
                // Write status 0 to the client
                out.writeInt(0);
                out.flush();
                break;

            }
                default:
                    throw new IOException(
                            "Unknown message type: " + messageType);
            }


            // Send the reply
            out.flush();

        } catch (IOException e) {
            // Ignore bad connections, timeouts, and disconnected peers
        }
    }

    // STEP 4: Stop the server
    public void stopServer() {

        try {
            if (serverSocket != null) {
                serverSocket.close();
            }
        } catch (IOException e) {
            // Ignore close errors
        }

        if (threadPool != null) {
            threadPool.shutdownNow();
        }
    }
}
