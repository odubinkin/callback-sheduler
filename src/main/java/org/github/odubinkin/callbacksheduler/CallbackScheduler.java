package org.github.odubinkin.callbacksheduler;

import java.time.Instant;

interface CallbackScheduler extends AutoCloseable {
    /**
     * Schedules a callback to be executed at (or shortly after) the given instant.
     *
     * @param callback callback to execute
     * @param when target execution time
     * @throws InterruptedException if the calling thread is interrupted while submitting
     */
    void schedule(Runnable callback, Instant when) throws InterruptedException;
}
