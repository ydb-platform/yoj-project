package tech.ydb.yoj.repository.ydb;

import com.google.common.base.Preconditions;
import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;
import tech.ydb.core.Result;
import tech.ydb.core.grpc.GrpcTransport;
import tech.ydb.table.Session;
import tech.ydb.table.SessionPoolStats;
import tech.ydb.table.TableClient;
import tech.ydb.yoj.InternalApi;
import tech.ydb.yoj.repository.ydb.YdbRepository.Settings;
import tech.ydb.yoj.tracer.YojTracer;
import tech.ydb.yoj.util.lang.Exceptions;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

@InternalApi
@RequiredArgsConstructor(access = AccessLevel.PRIVATE)
final class YojMeteredTableClient implements TableClient {
    private final ReadWriteLock lifecycle = new ReentrantReadWriteLock();
    private volatile boolean closed;

    private final TableClient delegate;
    private final SessionPoolStats emptyPoolStats;
    private final YojTracer.SessionPool metrics;

    public static TableClient newClient(YdbConfig config, Settings repositorySettings, GrpcTransport transport) {
        var emptyPoolStats = new EmptyPoolStats(config.getSessionPoolMin(), config.getSessionPoolMax());
        var settings = repositorySettings.metrics();
        var delegate = buildTableClient(repositorySettings, transport).keepQueryText(false)
                .sessionKeepAliveTime(config.getSessionKeepAliveTime())
                .sessionMaxIdleTime(config.getSessionMaxIdleTime())
                .sessionPoolSize(config.getSessionPoolMin(), config.getSessionPoolMax())
                .build();
        try {
            var metrics = settings.tracer().registerSessionPool(
                    settings.repositoryLabel(), () -> snapshot(delegate.sessionPoolStats())
            );
            return new YojMeteredTableClient(delegate, emptyPoolStats, metrics);
        } catch (Throwable failure) {
            SessionClient.closeOnFailure(failure, delegate);
            throw failure;
        }
    }

    @Override
    public void close() {
        lifecycle.writeLock().lock();
        try {
            if (!closed) {
                closed = true;
                Exceptions.closeAll(metrics, delegate);
            }
        } finally {
            lifecycle.writeLock().unlock();
        }
    }

    @Override
    public CompletableFuture<Result<Session>> createSession(Duration duration) {
        YojTracer.Timer timer;
        CompletableFuture<Result<Session>> acquisition;
        // The SDK enqueues the request and schedules its timeout before returning the future.
        // Keep the pool open until the SDK returns, without waiting for the session itself.
        lifecycle.readLock().lock();
        try {
            Preconditions.checkState(!closed, "Cannot call createSession() on a closed TableClient");
            timer = metrics.startAcquireTimer();
            try {
                acquisition = delegate.createSession(duration);
            } catch (Throwable failure) {
                SessionClient.closeOnFailure(failure, timer);
                throw failure;
            }
        } finally {
            lifecycle.readLock().unlock();
        }

        if (timer != YojTracer.Timer.NONE) {
            acquisition.whenComplete((_1, _2) -> timer.close());
        }
        // Return the SDK future so a timer failure cannot hide a successful acquisition.
        return acquisition;
    }

    @Override
    public ScheduledExecutorService getScheduler() {
        Preconditions.checkState(!closed, "Cannot call getScheduler() on a closed TableClient");
        return delegate.getScheduler();
    }

    @Override
    public SessionPoolStats sessionPoolStats() {
        return closed ? emptyPoolStats : delegate.sessionPoolStats();
    }

    private static YojTracer.SessionPoolStats snapshot(SessionPoolStats stats) {
        return YojTracer.SessionPoolStats.builder()
                .minSize(stats.getMinSize())
                .maxSize(stats.getMaxSize())
                .idleCount(stats.getIdleCount())
                .acquiredCount(stats.getAcquiredCount())
                .pendingAcquireCount(stats.getPendingAcquireCount())
                .acquiredTotal(stats.getAcquiredTotal())
                .releasedTotal(stats.getReleasedTotal())
                .requestedTotal(stats.getRequestedTotal())
                .createdTotal(stats.getCreatedTotal())
                .failedTotal(stats.getFailedTotal())
                .deletedTotal(stats.getDeletedTotal())
                .build();
    }

    private static TableClient.Builder buildTableClient(Settings repositorySettings, GrpcTransport transport) {
        // TODO(nvamelichev@): Replace this with expression switch with type pattern as soon as we migrate to Java 21+
        var queryImplementation = repositorySettings.queryImplementation();
        if (queryImplementation instanceof QueryImplementation.TableService) {
            return TableClient.newClient(transport);
        } else if (queryImplementation instanceof QueryImplementation.QueryService) {
            return tech.ydb.query.impl.TableClientImpl.newClient(transport);
        } else {
            throw new UnsupportedOperationException(
                    "Unknown QueryImplementation: <" + queryImplementation.getClass() + ">"
            );
        }
    }

    @RequiredArgsConstructor
    private static final class EmptyPoolStats implements SessionPoolStats {
        private final int minSize;
        private final int maxSize;

        @Override
        public int getMinSize() {
            return this.minSize;
        }

        @Override
        public int getMaxSize() {
            return this.maxSize;
        }

        @Override
        public int getIdleCount() {
            return 0;
        }

        @Override
        public int getAcquiredCount() {
            return 0;
        }

        @Override
        public int getPendingAcquireCount() {
            return 0;
        }

        @Override
        public long getAcquiredTotal() {
            return 0;
        }

        @Override
        public long getReleasedTotal() {
            return 0;
        }

        @Override
        public long getRequestedTotal() {
            return 0;
        }

        @Override
        public long getCreatedTotal() {
            return 0;
        }

        @Override
        public long getFailedTotal() {
            return 0;
        }

        @Override
        public long getDeletedTotal() {
            return 0;
        }

        @Override
        public String toString() {
            return "EmptySessionPoolStats{minSize=" + minSize + ", maxSize=" + maxSize + "}";
        }
    }
}
