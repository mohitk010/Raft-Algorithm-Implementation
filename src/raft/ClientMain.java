
package raft;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.List;
import java.util.Scanner;

public class ClientMain {

    // Response status codes
    private static final int STATUS_OK = 0;
    private static final int STATUS_NOT_LEADER = 1;
    private static final int STATUS_FAILED = 2;

    // Client-side socket timeouts
    private static final int CONNECT_TIMEOUT_MS = 1000;
    private static final int READ_TIMEOUT_MS = 3000;

    // Retry settings
    private static final int RETRY_TIMEOUT_MS = 5000;
    private static final int RETRY_DELAY_MS = 100;

    // --------------------------------------------------
    // 1. Result holder
    // --------------------------------------------------

    private static class Result {
        final int status;
        final int leaderId;
        final boolean found;
        final String value;

        Result(int status, int leaderId, boolean found, String value) {
            this.status = status;
            this.leaderId = leaderId;
            this.found = found;
            this.value = value;
        }
    }

    // Allows the retry method to accept either PUT or GET.
    @FunctionalInterface
    private interface Request {
        Result send(InetSocketAddress address);
    }

    // --------------------------------------------------
    // 2. Send PUT request
    // --------------------------------------------------

    private static Result sendPut(
            InetSocketAddress address,
            String key,
            String value) {

        try (Socket socket = new Socket()) {

            socket.connect(address, CONNECT_TIMEOUT_MS);
            socket.setSoTimeout(READ_TIMEOUT_MS);

            DataOutputStream out =
                    new DataOutputStream(socket.getOutputStream());

            DataInputStream in =
                    new DataInputStream(socket.getInputStream());

            // Send request
            out.writeInt(MessageType.CLIENT_PUT);
            out.writeUTF(key);
            out.writeUTF(value);
            out.flush();

            // Read response
            int status = in.readInt();

            int leaderId = -1;

            if (status == STATUS_NOT_LEADER) {
                leaderId = in.readInt();
            }

            return new Result(status, leaderId, false, null);

        } catch (IOException e) {
            return new Result(STATUS_FAILED, -1, false, null);
        }
    }

    // --------------------------------------------------
    // 3. Send GET request
    // --------------------------------------------------

    private static Result sendGet(
            InetSocketAddress address,
            String key) {

        try (Socket socket = new Socket()) {

            socket.connect(address, CONNECT_TIMEOUT_MS);
            socket.setSoTimeout(READ_TIMEOUT_MS);

            DataOutputStream out =
                    new DataOutputStream(socket.getOutputStream());

            DataInputStream in =
                    new DataInputStream(socket.getInputStream());

            // Send request
            out.writeInt(MessageType.CLIENT_GET);
            out.writeUTF(key);
            out.flush();

            // Read response
            int status = in.readInt();

            int leaderId = -1;
            boolean found = false;
            String value = null;

            if (status == STATUS_NOT_LEADER) {

                leaderId = in.readInt();

            } else if (status == STATUS_OK) {

                found = in.readBoolean();

                if (found) {
                    value = in.readUTF();
                }
            }

            return new Result(status, leaderId, found, value);

        } catch (IOException e) {
            return new Result(STATUS_FAILED, -1, false, null);
        }
    }

    // --------------------------------------------------
    // 4. Retry wrapper
    // --------------------------------------------------

    private static Result sendWithRetry(
            ClusterConfig config,
            Request request) {

        List<Integer> nodeIds = config.allIds();

        if (nodeIds.isEmpty()) {
            return new Result(STATUS_FAILED, -1, false, null);
        }

        // Start with the first node in the configuration.
        int targetId = nodeIds.get(0);

        long deadline =
                System.currentTimeMillis() + RETRY_TIMEOUT_MS;

        while (System.currentTimeMillis() < deadline) {

            InetSocketAddress address = config.addressOf(targetId);

            Result result = request.send(address);

            // Request succeeded.
            if (result.status == STATUS_OK) {
                return result;
            }

            // Server tells us who the leader is.
            if (result.status == STATUS_NOT_LEADER
                    && nodeIds.contains(result.leaderId)) {

                targetId = result.leaderId;
                continue;
            }

            // Otherwise, move to the next configured node.
            int currentIndex = nodeIds.indexOf(targetId);
            int nextIndex = (currentIndex + 1) % nodeIds.size();

            targetId = nodeIds.get(nextIndex);

            // Wait before trying another node.
            if (System.currentTimeMillis() < deadline) {
                try {
                    Thread.sleep(RETRY_DELAY_MS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return new Result(STATUS_FAILED, -1, false, null);
                }
            }
        }

        return new Result(STATUS_FAILED, -1, false, null);
    }

    // --------------------------------------------------
    // 5. Main CLI
    // --------------------------------------------------

    public static void main(String[] args) {

        // Check arguments
        if (args.length != 1) {
            System.out.println(
                    "Usage: java -cp out raft.ClientMain <configPath>"
            );
            return;
        }

        // Load cluster configuration
        ClusterConfig config;

        try {
            config = ClusterConfig.load(args[0]);
        } catch (IOException e) {
            System.err.println(
                    "Failed to load cluster configuration: "
                            + e.getMessage()
            );
            return;
        }

        System.out.println("Connected to Raft cluster.");
        System.out.println(
                "Commands: put <key> <value>, get <key>, exit"
        );

        Scanner scanner = new Scanner(System.in);

        while (true) {

            System.out.print("> ");

            if (!scanner.hasNextLine()) {
                break;
            }

            String line = scanner.nextLine().trim();

            if (line.isEmpty()) {
                continue;
            }

            String[] parts = line.split("\\s+");

            String command = parts[0].toLowerCase();

            // EXIT
            if (command.equals("exit")) {
                break;
            }

            // PUT
            if (command.equals("put")) {

                if (parts.length != 3) {
                    System.out.println("Usage: put <key> <value>");
                    continue;
                }

                String key = parts[1];
                String value = parts[2];

                Result result = sendWithRetry(
                        config,
                        address -> sendPut(address, key, value)
                );

                if (result.status == STATUS_OK) {
                    System.out.println("PUT successful.");
                } else {
                    System.out.println(
                            "PUT failed: cluster did not respond."
                    );
                }

            // GET
            } else if (command.equals("get")) {

                if (parts.length != 2) {
                    System.out.println("Usage: get <key>");
                    continue;
                }

                String key = parts[1];

                Result result = sendWithRetry(
                        config,
                        address -> sendGet(address, key)
                );

                if (result.status == STATUS_OK) {

                    if (result.found) {
                        System.out.println(key + " = " + result.value);
                    } else {
                        System.out.println("Key not found.");
                    }

                } else {
                    System.out.println(
                            "GET failed: cluster did not respond."
                    );
                }

            } else {

                System.out.println(
                        "Unknown command. Use: put <key> <value>, "
                                + "get <key>, exit"
                );
            }
        }

        scanner.close();
        System.out.println("Client exiting.");
    }
}
