package tech.ydb.yoj.tracer;

import lombok.Builder;

import java.util.function.Supplier;

/**
 * Hooks for transaction and session pool instrumentation, independent of any metrics backend.
 * Implementations must be thread-safe and must not throw from instrumentation methods.
 * All hooks default to no-ops, so implementations can override only the events they need.
 */
public interface YojTracer {
    /** No-op tracer used when no tracer is supplied. */
    YojTracer NONE = new YojTracer() { };

    /**
     * Starts timing the entire transaction, including all attempts and delays between retries.
     *
     * @param txName transaction name shared by all attempts
     * @return timer closed when transaction execution ends, whether it succeeds or fails
     */
    default Timer startTotalDurationTimer(String txName) {
        return Timer.NONE;
    }

    /**
     * Starts timing a single attempt, including the work of starting the transaction.
     *
     * @param txName transaction name shared by all attempts
     * @return timer closed when this attempt ends, before any retry delay
     */
    default Timer startAttemptDurationTimer(String txName) {
        return Timer.NONE;
    }

    /**
     * Called after a successful commit. A successful dry run reports a rollback instead.
     *
     * @param txName name of the committed transaction
     */
    default void onCommit(String txName) {
    }

    /**
     * Called when transaction execution throws a non-retryable exception (including a business logic exception),
     * or after a successful dry run.
     *
     * @param txName transaction name
     * @param exception the exception that ended execution, or {@code null} for a successful dry run
     */
    default void onRollback(String txName, Throwable exception) {
    }

    /**
     * Called after {@link #onRollback(String, Throwable)} for a successful dry run.
     *
     * @param txName transaction name
     */
    default void onDryRun(String txName) {
    }

    /**
     * Called for every retryable exception, even when no attempts remain.
     *
     * @param txName transaction name
     * @param exception retryable exception that ended the attempt
     */
    default void onRetry(String txName, Throwable exception) {
    }

    /**
     * Called after {@link #onRetry(String, Throwable)} when the transaction exhausts its retries.
     *
     * @param txName transaction name
     * @param exception retryable exception from the final attempt
     */
    default void onFailure(String txName, Throwable exception) {
    }

    /**
     * Reports how many attempts the transaction used, whether it succeeded or failed.
     *
     * @param txName transaction name
     * @param attempts total number of attempts, including the initial attempt
     */
    default void observeAttempts(String txName, int attempts) {
    }

    /**
     * Registers a session pool for tracing. The tracer must stop reading statistics before
     * {@link SessionPool#close()} returns.
     *
     * @param repositoryLabel label identifying the repository, unique among active pools using this tracer
     * @param statsSupplier supplies a fresh snapshot of the pool's statistics
     * @return registration closed before the underlying client shuts down
     */
    default SessionPool registerSessionPool(String repositoryLabel, Supplier<SessionPoolStats> statsSupplier) {
        return SessionPool.NONE;
    }

    /** A timer that records elapsed time when closed, without checked exceptions. */
    @FunctionalInterface
    interface Timer extends AutoCloseable {
        Timer NONE = () -> { };

        /** Records the elapsed time. */
        @Override
        void close();
    }

    /** Instrumentation owned by one session pool. */
    interface SessionPool extends AutoCloseable {
        SessionPool NONE = new SessionPool() { };

        /**
         * Starts timing a session acquisition. An outstanding timer can finish after the pool closes.
         *
         * @return timer closed when acquisition succeeds, fails, or is cancelled
         */
        default Timer startAcquireTimer() {
            return Timer.NONE;
        }

        /** Unregisters the pool and stops reading its statistics. Repeated calls have no effect. */
        @Override
        default void close() {
        }
    }

    /**
     * A snapshot of session pool statistics, independent of the YDB SDK.
     *
     * @param minSize minimum pool size retained during idle session cleanup
     * @param maxSize configured maximum pool size
     * @param idleCount sessions available for reuse
     * @param acquiredCount sessions currently held by callers
     * @param pendingAcquireCount requests waiting for a session
     * @param acquiredTotal total successful acquisitions
     * @param releasedTotal total sessions released by callers
     * @param requestedTotal total requests by the pool to create a session
     * @param createdTotal total sessions created
     * @param failedTotal total failed attempts to create a session
     * @param deletedTotal total requests by the pool to delete a session
     */
    @Builder
    record SessionPoolStats(
            int minSize,
            int maxSize,
            int idleCount,
            int acquiredCount,
            int pendingAcquireCount,
            long acquiredTotal,
            long releasedTotal,
            long requestedTotal,
            long createdTotal,
            long failedTotal,
            long deletedTotal
    ) {
    }
}
