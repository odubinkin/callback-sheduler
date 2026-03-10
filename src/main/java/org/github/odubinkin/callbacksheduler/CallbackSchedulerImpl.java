package org.github.odubinkin.callbacksheduler;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/**
 * A custom callback scheduler implementation based on:
 * a single dispatcher thread that tracks due tasks in time order,
 * and dedicated callback threads started on demand.
 *
 * This implementation does not use {@code ScheduledExecutorService}; it demonstrates
 * a manual scheduling approach with explicit synchronization, bounded concurrency,
 * and explicit shutdown policies.
 *
 * Thread-safety: this class is safe to use concurrently from multiple threads.
 */
public class CallbackSchedulerImpl implements CallbackScheduler {
    /**
     * Defines how {@link #close(CloseBehavior)} handles tasks that are scheduled
     * but not yet executed.
     */
    public enum CloseBehavior {
        /**
         * Cancel all pending tasks immediately on close.
         */
        CANCEL_TASKS,
        /**
         * Start all pending tasks immediately on close, without waiting for their scheduled time.
         * Concurrency is still limited by {@code maxThreads}.
         */
        FINISH_NOW,
        /**
         * Keep pending tasks and let the scheduler execute them at their scheduled time.
         */
        FINISH_INTIME
    }

    private final ReentrantLock schedulerLock = new ReentrantLock();
    private final Condition schedulerSignal = schedulerLock.newCondition();
    private final Condition slotAvailable = schedulerLock.newCondition();
    private final Condition allTasksFinished = schedulerLock.newCondition();
    private final NavigableMap<Instant, Deque<Runnable>> tasksByTime = new TreeMap<>();
    private final Consumer<Throwable> errorHandler;
    private final int maxThreads;
    private final Thread dispatcherThread;

    private volatile boolean closed;
    private volatile CloseBehavior closeBehavior = CloseBehavior.CANCEL_TASKS;
    private int activeThreads;

    CallbackSchedulerImpl() {
        this(Runtime.getRuntime().availableProcessors() * 2, Throwable::printStackTrace);
    }

    CallbackSchedulerImpl(int maxThreads) {
        this(maxThreads, Throwable::printStackTrace);
    }

    /**
     * Creates scheduler with custom max number of active callback threads and error handler.
     *
     * @param maxThreads max number of concurrently running callback threads, must be {@code >= 1}
     * @param errorHandler callback for handling exceptions thrown by scheduler internals
     *                     or user callbacks
     */
    CallbackSchedulerImpl(int maxThreads, Consumer<Throwable> errorHandler) {
        if (maxThreads < 1) {
            throw new IllegalArgumentException("maxThreads must be >= 1");
        }
        this.maxThreads = maxThreads;
        this.errorHandler = Objects.requireNonNull(errorHandler, "errorHandler must not be null");

        this.dispatcherThread = new Thread(this::dispatchLoop, "callback-scheduler-dispatcher");
        this.dispatcherThread.start();
    }

    /**
     * Adds callback to the scheduler.
     *
     * If {@code when} is in the past, callback is dispatched as soon as possible.
     * If scheduler is already closed, submission is rejected.
     *
     * @param callback callback to execute
     * @param when target execution time
     * @throws InterruptedException if interrupted while acquiring scheduler lock
     * @throws RejectedExecutionException if scheduler is already closed
     */
    @Override
    public void schedule(Runnable callback, Instant when) throws InterruptedException {
        Objects.requireNonNull(callback, "callback must not be null");
        Objects.requireNonNull(when, "when must not be null");

        schedulerLock.lockInterruptibly();
        try {
            if (closed) {
                throw new RejectedExecutionException("Scheduler is closed");
            }

            Instant previousFirst = tasksByTime.isEmpty() ? null : tasksByTime.firstKey();
            tasksByTime.computeIfAbsent(when, key -> new ArrayDeque<>()).addLast(callback);

            if (previousFirst == null || !when.isAfter(previousFirst)) {
                schedulerSignal.signal();
            }
        } finally {
            schedulerLock.unlock();
        }
    }

    /**
     * Closes scheduler with default behavior: {@link CloseBehavior#CANCEL_TASKS}.
     *
     * @throws InterruptedException if interrupted while waiting for scheduler threads to stop
     */
    @Override
    public void close() throws InterruptedException {
        close(CloseBehavior.CANCEL_TASKS);
    }

    /**
     * Closes scheduler using a selected shutdown behavior.
     *
     * After close starts, new submissions are rejected.
     * In {@link CloseBehavior#CANCEL_TASKS} mode, pending tasks are dropped.
     * In {@link CloseBehavior#FINISH_NOW} mode, pending tasks are started immediately
     * (respecting {@code maxThreads}) and then scheduler threads are stopped.
     * In {@link CloseBehavior#FINISH_INTIME} mode, pending tasks are executed at their
     * scheduled time and then scheduler threads are stopped.
     *
     * @param behavior shutdown policy
     * @throws InterruptedException if interrupted while waiting for scheduler threads to stop
     */
    public void close(CloseBehavior behavior) throws InterruptedException {
        Objects.requireNonNull(behavior, "behavior must not be null");
        schedulerLock.lock();
        try {
            if (closed) {
                return;
            }
            closed = true;
            closeBehavior = behavior;
            if (behavior == CloseBehavior.CANCEL_TASKS) {
                tasksByTime.clear();
            }
            schedulerSignal.signalAll();
            slotAvailable.signalAll();
        } finally {
            schedulerLock.unlock();
        }

        dispatcherThread.join();

        schedulerLock.lockInterruptibly();
        try {
            while (activeThreads > 0) {
                allTasksFinished.await();
            }
        } finally {
            schedulerLock.unlock();
        }
    }

    // Dispatcher waits for due tasks and starts callback threads respecting maxThreads.
    private void dispatchLoop() {
        try {
            while (true) {
                List<Runnable> dueTasks = waitAndCollectDueTasks();
                if (dueTasks == null) {
                    return;
                }
                for (Runnable dueTask : dueTasks) {
                    if (!startCallbackWhenSlotAvailable(dueTask)) {
                        return;
                    }
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            handleThrowable(e);
        }
    }

    // Blocks until tasks are due, then atomically extracts all currently due callbacks.
    private List<Runnable> waitAndCollectDueTasks() throws InterruptedException {
        List<Runnable> dueTasks = new ArrayList<>();

        schedulerLock.lockInterruptibly();
        try {
            while (true) {
                if (shouldStopDispatcherLocked()) {
                    return null;
                }

                if (tasksByTime.isEmpty()) {
                    schedulerSignal.await();
                    continue;
                }

                if (closed && closeBehavior == CloseBehavior.FINISH_NOW) {
                    while (!tasksByTime.isEmpty()) {
                        dueTasks.addAll(tasksByTime.pollFirstEntry().getValue());
                    }
                    return dueTasks;
                }

                Instant nextExecutionTime = tasksByTime.firstKey();
                long nanosToWait = Duration.between(Instant.now(), nextExecutionTime).toNanos();
                if (nanosToWait > 0) {
                    schedulerSignal.awaitNanos(nanosToWait);
                    continue;
                }

                Instant now = Instant.now();
                while (!tasksByTime.isEmpty() && !tasksByTime.firstKey().isAfter(now)) {
                    Deque<Runnable> tasksAtTime = tasksByTime.pollFirstEntry().getValue();
                    dueTasks.addAll(tasksAtTime);
                }
                return dueTasks;
            }
        } finally {
            schedulerLock.unlock();
        }
    }

    // Starts a callback thread, waiting for a free slot when maxThreads is reached.
    private boolean startCallbackWhenSlotAvailable(Runnable task) throws InterruptedException {
        schedulerLock.lockInterruptibly();
        try {
            while (activeThreads >= maxThreads) {
                if (closed && closeBehavior == CloseBehavior.CANCEL_TASKS) {
                    return false;
                }
                slotAvailable.await();
            }

            if (closed && closeBehavior == CloseBehavior.CANCEL_TASKS) {
                return false;
            }

            Thread callbackThread = new Thread(() -> runCallback(task), "callback-scheduler-callback");
            callbackThread.start();
            activeThreads++;
            return true;
        } finally {
            schedulerLock.unlock();
        }
    }

    // Executes callback and always releases an active slot on completion.
    private void runCallback(Runnable task) {
        try {
            task.run();
        } catch (Exception e) {
            handleThrowable(e);
        } finally {
            schedulerLock.lock();
            try {
                activeThreads--;
                slotAvailable.signal();
                if (closed && activeThreads == 0) {
                    allTasksFinished.signalAll();
                }
            } finally {
                schedulerLock.unlock();
            }
        }
    }

    // Reports exceptions while preventing error-handler failures from breaking scheduler flow.
    private void handleThrowable(Throwable t) {
        try {
            errorHandler.accept(t);
        } catch (Exception ignored) {
            // ignore exceptions in error handler to keep scheduler alive
        }
    }

    // Decides whether dispatcher can stop based on close state and selected close behavior.
    private boolean shouldStopDispatcherLocked() {
        if (!closed) {
            return false;
        }
        if (closeBehavior == CloseBehavior.CANCEL_TASKS) {
            return true;
        }
        return tasksByTime.isEmpty();
    }
}
