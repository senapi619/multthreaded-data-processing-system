import java.io.*;
import java.util.*;
import java.util.concurrent.locks.*;

// Represents a unit of work for the worker threads
class Task {
    private final int taskId;
    private final int data;

    public Task(int taskId, int data) {
        this.taskId = taskId;
        this.data = data;
    }

    public int getTaskId() {
        return taskId;
    }

    public int getData() {
        return data;
    }
}

// A thread-safe shared queue for tasks
class SharedTaskQueue {
    private final Queue<Task> queue = new LinkedList<>();
    private final Lock lock = new ReentrantLock();
    private final Condition notEmpty = lock.newCondition();
    private boolean isFinished = false;

    public void addTask(Task task) {
        lock.lock();
        try {
            queue.offer(task);
            notEmpty.signal();
        } finally {
            lock.unlock();
        }
    }

    public Task getTask() throws InterruptedException {
        lock.lock();
        try {
            while (queue.isEmpty() && !isFinished) {
                notEmpty.await();
            }

            if (queue.isEmpty() && isFinished) {
                return null;
            }

            return queue.poll();
        } finally {
            lock.unlock();
        }
    }

    public void finish() {
        lock.lock();
        try {
            isFinished = true;
            notEmpty.signalAll();
        } finally {
            lock.unlock();
        }
    }
}

// Handles writing results to a file in a thread-safe manner
class ResultWriter {
    private final File outputFile;
    private final Lock lock = new ReentrantLock();

    public ResultWriter(String filePath) throws IOException {
        this.outputFile = new File(filePath);

        // Clear the file at the start
        try (BufferedWriter writer = new BufferedWriter(new FileWriter(outputFile, false))) {
            writer.write("");
        }
    }

    public void writeSuccess(int workerId, Task task, int result) {
        writeLine("SUCCESS: Worker " + workerId +
                " processed Task " + task.getTaskId() +
                ": input=" + task.getData() +
                " result=" + result);
    }

    public void writeFailure(int workerId, Task task, Exception exception) {
        writeLine("FAILED: Worker " + workerId +
                " failed Task " + task.getTaskId() +
                ": input=" + task.getData() +
                " error=" + exception.getMessage());
    }

    private void writeLine(String line) {
        lock.lock();
        try (BufferedWriter writer = new BufferedWriter(new FileWriter(outputFile, true))) {
            writer.write(line);
            writer.newLine();
        } catch (IOException e) {
            System.err.println("Error writing to results file: " + e.getMessage());
        } finally {
            lock.unlock();
        }
    }
}

// Worker thread implementation
class Worker implements Runnable {
    private final int workerId;
    private final SharedTaskQueue queue;
    private final ResultWriter writer;

    public Worker(int workerId, SharedTaskQueue queue, ResultWriter writer) {
        this.workerId = workerId;
        this.queue = queue;
        this.writer = writer;
    }

    @Override
    public void run() {
        System.out.println("Worker " + workerId + " started.");

        int successCount = 0;
        int errorCount = 0;

        try {
            while (true) {
                Task task = queue.getTask();

                if (task == null) {
                    break;
                }

                System.out.println("Worker " + workerId + " picked up Task " + task.getTaskId());

                try {
                    int result = processTask(task);

                    writer.writeSuccess(workerId, task, result);
                    successCount++;

                    System.out.println("Worker " + workerId + " completed Task " + task.getTaskId());
                } catch (IllegalArgumentException e) {
                    writer.writeFailure(workerId, task, e);
                    errorCount++;

                    System.err.println("Worker " + workerId +
                            " error processing Task " + task.getTaskId() +
                            ": " + e.getMessage());
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.err.println("Worker " + workerId + " interrupted while waiting for tasks.");
        } catch (Exception e) {
            System.err.println("Worker " + workerId + " encountered an unexpected error: " + e.getMessage());
        } finally {
            System.out.println("Worker " + workerId +
                    " finished. Processed " + successCount +
                    " successful tasks with " + errorCount + " errors.");
        }
    }

    private int processTask(Task task) throws InterruptedException {
        // Simulate computational work
        Thread.sleep(100);

        if (task.getData() < 0) {
            throw new IllegalArgumentException("negative data is not allowed: " + task.getData());
        }

        return task.getData() * task.getData();
    }
}

// Main application class
public class DataProcessingSystem {
    public static void main(String[] args) {
        final int NUM_WORKERS = 5;
        final int NUM_TASKS = 20;
        final String OUTPUT_FILE = "results.txt";

        System.out.println("=== Java Multi-threaded Data Processing System ===");
        System.out.println("Workers: " + NUM_WORKERS + ", Tasks: " + NUM_TASKS);
        System.out.println();

        SharedTaskQueue taskQueue = new SharedTaskQueue();

        ResultWriter resultWriter;
        try {
            resultWriter = new ResultWriter(OUTPUT_FILE);
        } catch (IOException e) {
            System.err.println("Error creating result writer: " + e.getMessage());
            return;
        }

        List<Thread> workers = new ArrayList<>();

        // Create and start worker threads
        for (int i = 1; i <= NUM_WORKERS; i++) {
            Thread workerThread = new Thread(new Worker(i, taskQueue, resultWriter));
            workers.add(workerThread);
            workerThread.start();
        }

        System.out.println("--- Adding tasks to queue ---");

        // Populate the queue with tasks
        for (int i = 1; i <= NUM_TASKS; i++) {
            int data = i * 10;

            // Every 5th task intentionally has invalid data
            // to demonstrate Java exception handling.
            if (i % 5 == 0) {
                data = -i;
            }

            Task task = new Task(i, data);
            taskQueue.addTask(task);

            System.out.println("Main added Task " + task.getTaskId() + " with data " + task.getData());
        }

        System.out.println("--- No more tasks will be added. Closing queue. ---");
        taskQueue.finish();

        // Wait for all worker threads to complete
        for (Thread worker : workers) {
            try {
                worker.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                System.err.println("Main thread interrupted while waiting for workers.");
                break;
            }
        }

        System.out.println();
        System.out.println("All workers completed. Results saved to " + OUTPUT_FILE);

        displayResults(OUTPUT_FILE);
    }

    private static void displayResults(String filename) {
        System.out.println();
        System.out.println("--- Results from " + filename + " ---");

        int totalRecords = 0;
        int successCount = 0;
        int failedCount = 0;

        try (BufferedReader reader = new BufferedReader(new FileReader(filename))) {
            String line;

            while ((line = reader.readLine()) != null) {
                System.out.println(line);

                totalRecords++;

                if (line.startsWith("SUCCESS")) {
                    successCount++;
                } else if (line.startsWith("FAILED")) {
                    failedCount++;
                }
            }
        } catch (IOException e) {
            System.err.println("Error reading results file: " + e.getMessage());
        }

        System.out.println();
        System.out.println("Total task records written: " + totalRecords);
        System.out.println("Successful tasks: " + successCount);
        System.out.println("Failed tasks: " + failedCount);
    }
}