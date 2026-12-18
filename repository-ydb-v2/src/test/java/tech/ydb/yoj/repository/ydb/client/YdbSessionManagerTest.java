package tech.ydb.yoj.repository.ydb.client;

import org.junit.Test;
import tech.ydb.core.Result;
import tech.ydb.core.Status;
import tech.ydb.core.StatusCode;
import tech.ydb.table.Session;
import tech.ydb.table.TableClient;
import tech.ydb.yoj.repository.db.exception.QueryInterruptedException;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

public class YdbSessionManagerTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(1);
    private final TableClient tableClient = mock(TableClient.class);
    private final Session session = mock(Session.class);
    private final YdbSessionManager manager = new YdbSessionManager(tableClient, TIMEOUT);

    @Test
    public void interruptBeforeMappedAcquisitionCompletesReleasesLateSession() {
        var pool = new CompletableFuture<Session>();
        when(tableClient.createSession(TIMEOUT)).thenReturn(pool.thenApply(Result::success));

        Thread.currentThread().interrupt();
        assertInterruptedAcquisition();
        pool.complete(session);

        verify(session).close();
    }

    @Test
    public void interruptRacingWithSuccessfulAcquisitionReleasesSession() {
        var acquisition = new CompletableFuture<Result<Session>>() {
            @Override
            public Result<Session> get() throws InterruptedException {
                // Model the pool completing between the wait being interrupted and YOJ handling it.
                complete(Result.success(session));
                throw new InterruptedException();
            }
        };
        when(tableClient.createSession(TIMEOUT)).thenReturn(acquisition);

        assertInterruptedAcquisition();

        verify(session).close();
    }

    @Test
    public void successfulAcquisitionTransfersSessionToCaller() {
        when(tableClient.createSession(TIMEOUT)).thenReturn(CompletableFuture.completedFuture(Result.success(session)));

        assertThat(manager.getSession()).isSameAs(session);
        verifyNoInteractions(session);
    }

    @Test
    public void interruptFollowedByPoolTimeoutHasNoSessionToRelease() {
        var acquisition = new CompletableFuture<Result<Session>>();
        when(tableClient.createSession(TIMEOUT)).thenReturn(acquisition);

        Thread.currentThread().interrupt();
        assertInterruptedAcquisition();
        var timeout = spy(Result.<Session>fail(Status.of(StatusCode.CLIENT_DEADLINE_EXPIRED)));
        acquisition.complete(timeout);

        verify(timeout).isSuccess();
        verify(timeout, never()).getValue();
    }

    private void assertInterruptedAcquisition() {
        try {
            assertThatExceptionOfType(QueryInterruptedException.class).isThrownBy(manager::getSession);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }
}
