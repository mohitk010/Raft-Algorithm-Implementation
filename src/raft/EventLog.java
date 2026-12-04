
package raft;

import java.io.BufferedWriter;
import java.io.FileWriter;
import java.io.IOException;
import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

public class EventLog {

    private static BlockingQueue<String> queue;
    private static int nodeId;
    private static Thread writerThread;

    public static synchronized void init(int id) {

        if (writerThread != null) {
            return;
        }

        nodeId = id;
        queue = new LinkedBlockingQueue<>();

        try {
            BufferedWriter writer = new BufferedWriter(
                    new FileWriter("event_log_node" + id + ".txt", true)
            );

            // One background thread handles all file writes.
            writerThread = new Thread(() -> {

                SimpleDateFormat formatter =
                        new SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS");

                while (true) {

                    try {
                        String line = queue.take();

                        writer.write(line);
                        writer.newLine();
                        writer.flush();

                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;

                    } catch (IOException e) {
                        e.printStackTrace();
                    }
                }

                try {
                    writer.close();
                } catch (IOException e) {
                    e.printStackTrace();
                }

            });

            writerThread.setName("EventLog-Writer-" + id);
            writerThread.setDaemon(true);
            writerThread.start();

            SimpleDateFormat formatter =
            new SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS");

            String timestamp = formatter.format(new Date());

            queue.offer(
                "========== New run: node " + id
                + " started at " + timestamp
                + " =========="
            );

        } catch (IOException e) {
            System.err.println(
                    "Failed to initialize event log for node " + id
            );
            e.printStackTrace();

            // Leave logger uninitialized.
            writerThread = null;
            queue = null;
        }
    }

    /**
     * Add an event to the logging queue.
     * This method performs no file I/O.
     */
    public static void log(int term, Role role, String message) {

        BlockingQueue<String> currentQueue = queue;

        // Logging is optional. If init() was never called, do nothing.
        if (currentQueue == null) {
            return;
        }

        long timestamp = System.currentTimeMillis();

        SimpleDateFormat formatter =
                new SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS");

        String formattedTimestamp =
                formatter.format(new Date(timestamp));

        String line = formattedTimestamp
                + ", node " + nodeId
                + ", term " + term
                + ", " + role
                + ", " + message;

        currentQueue.offer(line);
    }
}
