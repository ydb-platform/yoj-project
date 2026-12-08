package tech.ydb.yoj.repository.ydb.client;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tech.ydb.core.Result;
import tech.ydb.table.Session;
import tech.ydb.table.TableClient;
import tech.ydb.yoj.InternalApi;
import tech.ydb.yoj.repository.db.exception.QueryInterruptedException;
import tech.ydb.yoj.repository.db.exception.RetryableException;
import tech.ydb.yoj.repository.db.exception.UnavailableException;

import java.time.Duration;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

import static tech.ydb.yoj.util.lang.Interrupts.isThreadInterrupted;

@InternalApi
public final class YdbSessionManager implements SessionManager {
    private static final Logger log = LoggerFactory.getLogger(YdbSessionManager.class);
    private static final String REQUEST_GET_SESSION = "getSession";

    private final TableClient tableClient;
    private final Duration sessionTimeout;

    public YdbSessionManager(TableClient tableClient, Duration sessionCreationTimeout) {
        this.tableClient = tableClient;
        this.sessionTimeout = getSessionTimeout(sessionCreationTimeout);
    }

    @Override
    public Session getSession() {
        CompletableFuture<Result<Session>> future = tableClient.createSession(sessionTimeout);
        try {
            Result<Session> result = future.get();
            if (!result.isSuccess()) {
                YdbValidator.validate(REQUEST_GET_SESSION, result.getStatus(), result.toString());
            }
            return result.getValue();
        } catch (InterruptedException e) {
            // QueryService returns a mapped future. Cancelling it can hide a session already granted by the pool.
            // Observe the acquisition even if it completed just as get() was interrupted.
            future.thenAccept(YdbSessionManager::releaseAbandonedSession);
            Thread.currentThread().interrupt();
            throw new QueryInterruptedException("get session interrupted", e);
        } catch (CancellationException | CompletionException | ExecutionException e) {
            if (isThreadInterrupted(e)) {
                Thread.currentThread().interrupt();
                throw new QueryInterruptedException("get session interrupted", e);
            }
            YdbValidator.checkGrpcDeadlineAndCancellation(e.getMessage(), e);

            throw new UnavailableException("DB is unavailable", e);
        }
    }

    private static void releaseAbandonedSession(Result<Session> result) {
        if (result.isSuccess()) {
            try {
                result.getValue().close();
            } catch (RuntimeException e) {
                log.error("Failed to release a YDB session after acquisition was interrupted", e);
            }
        }
    }

    private static Duration getSessionTimeout(Duration timeout) {
        Duration max = Duration.ofMinutes(5);
        if (Duration.ZERO.equals(timeout) || timeout.compareTo(max) > 0) {
            return max;
        }
        return timeout;
    }

    @Override
    //todo: client load balancing
    public void warmup() {
        Session session = null;
        int maxRetrySessionCreateCount = 10;
        for (int i = 0; i < maxRetrySessionCreateCount; i++) {
            try {
                session = getSession();
                break;
            } catch (RetryableException ex) {
                if (i == maxRetrySessionCreateCount - 1) {
                    throw ex;
                }
            }
        }
        if (session != null) {
            session.close();
        }
    }
}
