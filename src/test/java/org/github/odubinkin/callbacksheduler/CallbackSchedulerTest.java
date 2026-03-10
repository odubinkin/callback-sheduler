package org.github.odubinkin.callbacksheduler;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.assertFalse;

public class CallbackSchedulerTest {
    private CallbackSchedulerImpl scheduler;

    @Before
    public void setUp() {
        scheduler = new CallbackSchedulerImpl();
    }

    @After
    public void tearDown() throws InterruptedException {
        scheduler.close();
    }

    @Test
    // Verifies a task scheduled in the near future is executed.
    public void testSimple() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);

        scheduler.schedule(latch::countDown, Instant.now().plusMillis(300));
        assertTrue(latch.await(2, TimeUnit.SECONDS));
    }

    @Test
    // Verifies a task scheduled in the past is executed immediately.
    public void testSimpleMinus() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);

        scheduler.schedule(latch::countDown, Instant.now().minusSeconds(2));
        assertTrue(latch.await(1, TimeUnit.SECONDS));
    }

    @Test
    // Verifies multiple tasks scheduled for the same instant are all executed.
    public void testTasksWithSameInstantAreNotLost() throws InterruptedException {
        int tasksCount = 3;
        CountDownLatch latch = new CountDownLatch(tasksCount);
        Instant sameTime = Instant.now().plusMillis(200);

        for (int i = 0; i < tasksCount; i++) {
            scheduler.schedule(latch::countDown, sameTime);
        }

        assertTrue(latch.await(2, TimeUnit.SECONDS));
    }

    @Test
    // Verifies one failing callback does not stop the scheduler from running next tasks.
    public void testCallbackExceptionDoesNotBreakScheduler() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);

        scheduler.schedule(() -> {
            throw new RuntimeException("boom");
        }, Instant.now().plusMillis(100));

        scheduler.schedule(latch::countDown, Instant.now().plusMillis(200));
        assertTrue(latch.await(2, TimeUnit.SECONDS));
    }

    @Test
    // Verifies a custom error handler receives callback exceptions and scheduler keeps working.
    public void testCustomErrorHandlerCatchesCallbackException() throws Exception {
        scheduler.close();

        CountDownLatch errorHandled = new CountDownLatch(1);
        CountDownLatch healthyTaskExecuted = new CountDownLatch(1);
        AtomicReference<Throwable> capturedError = new AtomicReference<>();
        scheduler = new CallbackSchedulerImpl(2, error -> {
            capturedError.set(error);
            errorHandled.countDown();
        });

        scheduler.schedule(() -> {
            throw new IllegalStateException("expected failure");
        }, Instant.now().plusMillis(100));
        scheduler.schedule(healthyTaskExecuted::countDown, Instant.now().plusMillis(150));

        assertTrue("Error handler should receive callback exception", errorHandled.await(2, TimeUnit.SECONDS));
        assertTrue("Scheduler should continue executing next tasks", healthyTaskExecuted.await(2, TimeUnit.SECONDS));
        assertTrue(capturedError.get() instanceof IllegalStateException);
        assertEquals("expected failure", capturedError.get().getMessage());
    }

    @Test
    // Verifies scheduler rejects new submissions after close.
    public void testCloseRejectsNewTasks() throws InterruptedException {
        scheduler.close();

        AtomicInteger calls = new AtomicInteger();
        try {
            scheduler.schedule(calls::incrementAndGet, Instant.now());
        } catch (RuntimeException expected) {
            assertEquals(0, calls.get());
            return;
        }
        throw new AssertionError("Expected scheduler to reject new tasks after close");
    }

    @Test
    // Verifies default close behavior cancels pending tasks.
    public void testCloseDefaultCancelsPendingTasks() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        scheduler.schedule(latch::countDown, Instant.now().plusMillis(400));

        scheduler.close();
        assertFalse(latch.await(700, TimeUnit.MILLISECONDS));
    }

    @Test
    // Verifies FINISH_INTIME executes pending tasks before close returns.
    public void testCloseFinishInTimeExecutesPendingTasks() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        scheduler.schedule(latch::countDown, Instant.now().plusMillis(200));

        scheduler.close(CallbackSchedulerImpl.CloseBehavior.FINISH_INTIME);
        assertEquals(0L, latch.getCount());
    }

    @Test
    // Verifies FINISH_NOW runs far-future tasks right away during shutdown.
    public void testCloseFinishNowExecutesFutureTasksImmediately() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        long startedAt = System.currentTimeMillis();
        scheduler.schedule(latch::countDown, Instant.now().plusSeconds(10));

        scheduler.close(CallbackSchedulerImpl.CloseBehavior.FINISH_NOW);

        long elapsedMs = System.currentTimeMillis() - startedAt;
        assertEquals(0L, latch.getCount());
        assertTrue("FINISH_NOW should not wait for original schedule", elapsedMs < 2_000);
    }

    @Test
    // Verifies maxThreads limits concurrent callback execution.
    public void testMaxThreadsLimitsConcurrentExecution() throws InterruptedException {
        scheduler.close();
        scheduler = new CallbackSchedulerImpl(1);

        CountDownLatch firstStarted = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        CountDownLatch secondStarted = new CountDownLatch(1);

        scheduler.schedule(() -> {
            firstStarted.countDown();
            try {
                releaseFirst.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, Instant.now().minusMillis(1));

        scheduler.schedule(secondStarted::countDown, Instant.now().minusMillis(1));

        assertTrue(firstStarted.await(1, TimeUnit.SECONDS));
        assertFalse(secondStarted.await(250, TimeUnit.MILLISECONDS));

        releaseFirst.countDown();
        assertTrue(secondStarted.await(1, TimeUnit.SECONDS));
    }

    @Test
    // Stress test: verifies concurrent submitters do not lose tasks or fail submission.
    public void testConcurrentSubmittersStress() throws InterruptedException {
        int submitters = 8;
        int tasksPerSubmitter = 150;
        int totalTasks = submitters * tasksPerSubmitter;

        CountDownLatch allDone = new CountDownLatch(totalTasks);
        CountDownLatch startGate = new CountDownLatch(1);
        AtomicReference<Throwable> submitFailure = new AtomicReference<>();
        List<Thread> producers = new ArrayList<>();

        for (int i = 0; i < submitters; i++) {
            Thread producer = new Thread(() -> {
                try {
                    startGate.await();
                    for (int j = 0; j < tasksPerSubmitter; j++) {
                        scheduler.schedule(allDone::countDown, Instant.now().plusMillis(j % 30));
                    }
                } catch (Throwable t) {
                    submitFailure.compareAndSet(null, t);
                }
            });
            producers.add(producer);
            producer.start();
        }

        startGate.countDown();
        for (Thread producer : producers) {
            producer.join();
        }

        assertEquals("No submitter should fail", null, submitFailure.get());
        assertTrue("All submitted tasks should be executed", allDone.await(8, TimeUnit.SECONDS));
    }

    @Test
    // Verifies FINISH_NOW drains and executes a large queued batch.
    public void testLargeQueueFinishNowExecutesAllTasks() throws InterruptedException {
        int tasks = 1000;
        CountDownLatch latch = new CountDownLatch(tasks);
        Instant farFuture = Instant.now().plusSeconds(30);

        for (int i = 0; i < tasks; i++) {
            scheduler.schedule(latch::countDown, farFuture);
        }

        scheduler.close(CallbackSchedulerImpl.CloseBehavior.FINISH_NOW);
        assertEquals("All queued tasks should be executed in FINISH_NOW", 0L, latch.getCount());
    }

    @Test
    // Verifies close(FINISH_INTIME) waits until scheduled time is reached.
    public void testCloseFinishInTimeWaitsForScheduledTime() throws Exception {
        CountDownLatch taskRan = new CountDownLatch(1);
        AtomicLong closeDurationMs = new AtomicLong(0);
        AtomicReference<Throwable> closeFailure = new AtomicReference<>();

        scheduler.schedule(taskRan::countDown, Instant.now().plusMillis(600));

        Thread closer = new Thread(() -> {
            long startedAt = System.currentTimeMillis();
            try {
                scheduler.close(CallbackSchedulerImpl.CloseBehavior.FINISH_INTIME);
            } catch (Throwable t) {
                closeFailure.set(t);
            } finally {
                closeDurationMs.set(System.currentTimeMillis() - startedAt);
            }
        });
        closer.start();

        assertFalse("Task should not run much earlier than its scheduled time",
                taskRan.await(200, TimeUnit.MILLISECONDS));
        assertTrue(taskRan.await(2, TimeUnit.SECONDS));
        closer.join(2_000);

        assertEquals("close(FINISH_INTIME) should not fail", null, closeFailure.get());
        assertFalse("closer thread must complete", closer.isAlive());
        assertTrue("close(FINISH_INTIME) should wait until scheduled time", closeDurationMs.get() >= 450);
    }

    @Test
    // Verifies close() can be interrupted while waiting for running tasks.
    public void testCloseCanBeInterruptedWhileWaitingForRunningTasks() throws Exception {
        scheduler.close();
        scheduler = new CallbackSchedulerImpl(1);

        CountDownLatch taskStarted = new CountDownLatch(1);
        CountDownLatch releaseTask = new CountDownLatch(1);
        CountDownLatch closeStarted = new CountDownLatch(1);
        AtomicReference<Throwable> closeFailure = new AtomicReference<>();

        scheduler.schedule(() -> {
            taskStarted.countDown();
            try {
                releaseTask.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, Instant.now().minusMillis(1));

        assertTrue(taskStarted.await(1, TimeUnit.SECONDS));

        Thread closer = new Thread(() -> {
            closeStarted.countDown();
            try {
                scheduler.close(CallbackSchedulerImpl.CloseBehavior.FINISH_NOW);
            } catch (Throwable t) {
                closeFailure.set(t);
            }
        });
        closer.start();

        assertTrue(closeStarted.await(1, TimeUnit.SECONDS));
        closer.interrupt();
        closer.join(2_000);

        assertTrue("close should stop with InterruptedException",
                closeFailure.get() instanceof InterruptedException);

        releaseTask.countDown();
    }
}
