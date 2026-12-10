package tech.ydb.yoj.repository.ydb;

import com.google.common.base.Preconditions;
import io.prometheus.client.Histogram;
import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;
import tech.ydb.core.Result;
import tech.ydb.core.grpc.GrpcTransport;
import tech.ydb.table.Session;
import tech.ydb.table.SessionPoolStats;
import tech.ydb.table.TableClient;
import tech.ydb.yoj.InternalApi;
import tech.ydb.yoj.repository.ydb.YdbRepository.Settings;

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
    private final String label;

    public static TableClient newClient(YdbConfig config, Settings repositorySettings, GrpcTransport transport) {
        var emptyPoolStats = new EmptyPoolStats(config.getSessionPoolMin(), config.getSessionPoolMax());
        var label = repositorySettings.metrics().repositoryLabel();
        var delegate = buildTableClient(repositorySettings, transport).keepQueryText(false)
                .sessionKeepAliveTime(config.getSessionKeepAliveTime())
                .sessionMaxIdleTime(config.getSessionMaxIdleTime())
                .sessionPoolSize(config.getSessionPoolMin(), config.getSessionPoolMax())
                .build();
        try {
            SessionMetrics.init(label, delegate::sessionPoolStats);
            return new YojMeteredTableClient(delegate, emptyPoolStats, label);
        } catch (RuntimeException | Error failure) {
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
                delegate.close();
            }
        } finally {
            lifecycle.writeLock().unlock();
        }
    }

    @Override
    public CompletableFuture<Result<Session>> createSession(Duration duration) {
        var timer = SessionMetrics.acquireDurationSeconds(label);
        try {
            var acquisition = startAcquisition(duration);
            acquisition.whenComplete((_1, _2) -> observeAcquireDuration(timer));
            // A failure in the metrics callback must not hide a successful acquisition.
            return acquisition;
        } catch (Exception e) {
            // Could not create CompletableFuture for creating the session, or add a whenComplete() handler to the CF
            try {
                observeAcquireDuration(timer);
            } catch (Exception suppressed) {
                e.addSuppressed(suppressed);
            }
            throw e;
        }
    }

    private CompletableFuture<Result<Session>> startAcquisition(Duration duration) {
        // The SDK enqueues the request and schedules its timeout before returning the future.
        // Keep the pool open until the caller can observe that future.
        lifecycle.readLock().lock();
        try {
            Preconditions.checkState(!closed, "Cannot call createSession() on a closed TableClient");
            return delegate.createSession(duration);
        } finally {
            lifecycle.readLock().unlock();
        }
    }

    private void observeAcquireDuration(Histogram.Timer timer) {
        if (!closed) {
            timer.observeDuration();
        }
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
