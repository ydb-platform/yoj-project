package tech.ydb.yoj.repository.ydb;

import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import tech.ydb.core.Result;
import tech.ydb.core.grpc.GrpcTransport;
import tech.ydb.table.Session;
import tech.ydb.table.SessionPoolStats;
import tech.ydb.table.TableClient;
import tech.ydb.yoj.tracer.YojTracer;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class YojMeteredTableClientTest {
    private final TableClient delegate = mock(TableClient.class);
    private final YojTracer tracer = mock(YojTracer.class);
    private final YojTracer.SessionPool pool = mock(YojTracer.SessionPool.class);

    @Before
    public void setUp() {
        when(tracer.registerSessionPool(eq("orders"), any())).thenReturn(pool);
    }

    @Test
    public void failedMetricsInitializationClosesSdkPool() {
        var failure = new IllegalStateException("Metrics failed");
        when(tracer.registerSessionPool(eq("orders"), any())).thenThrow(failure);
        doThrow(failure).when(delegate).close();

        assertThatIllegalStateException().isThrownBy(this::newClient).isSameAs(failure);

        verify(delegate).close();
    }

    @Test
    public void suppliesSdkIndependentStats() {
        var stats = mock(SessionPoolStats.class);
        when(stats.getMinSize()).thenReturn(1);
        when(stats.getMaxSize()).thenReturn(2);
        when(stats.getIdleCount()).thenReturn(3);
        when(stats.getAcquiredCount()).thenReturn(4);
        when(stats.getPendingAcquireCount()).thenReturn(5);
        when(stats.getAcquiredTotal()).thenReturn(6L);
        when(stats.getReleasedTotal()).thenReturn(7L);
        when(stats.getRequestedTotal()).thenReturn(8L);
        when(stats.getCreatedTotal()).thenReturn(9L);
        when(stats.getFailedTotal()).thenReturn(10L);
        when(stats.getDeletedTotal()).thenReturn(11L);
        when(delegate.sessionPoolStats()).thenReturn(stats);

        try (var client = newClient()) {
            ArgumentCaptor<Supplier<YojTracer.SessionPoolStats>> supplier = ArgumentCaptor.captor();
            verify(tracer).registerSessionPool(eq("orders"), supplier.capture());
            assertThat(supplier.getValue().get()).isEqualTo(YojTracer.SessionPoolStats.builder()
                    .minSize(1)
                    .maxSize(2)
                    .idleCount(3)
                    .acquiredCount(4)
                    .pendingAcquireCount(5)
                    .acquiredTotal(6)
                    .releasedTotal(7)
                    .requestedTotal(8)
                    .createdTotal(9)
                    .failedTotal(10)
                    .deletedTotal(11)
                    .build());
        }
    }

    @Test
    public void unregistersBeforeClosingDelegateAndPreservesBothFailures() {
        var client = newClient();
        var metricsFailure = new IllegalStateException("Cannot unregister pool");
        var delegateFailure = new IllegalStateException("Cannot close client");
        doThrow(metricsFailure).when(pool).close();
        doThrow(delegateFailure).when(delegate).close();

        assertThatIllegalStateException().isThrownBy(client::close).isSameAs(metricsFailure);
        assertThat(metricsFailure.getSuppressed()).containsExactly(delegateFailure);
        client.close();

        verify(pool).close();
        verify(delegate).close();
    }

    @Test
    public void closesEachAcquisitionTimerEvenWhenCompletionFollowsShutdown() {
        var firstTimer = mock(YojTracer.Timer.class);
        var pendingTimer = mock(YojTracer.Timer.class);
        when(pool.startAcquireTimer()).thenReturn(firstTimer).thenReturn(pendingTimer);
        var first = new CompletableFuture<Result<Session>>();
        var pending = new CompletableFuture<Result<Session>>();
        when(delegate.createSession(any())).thenReturn(first).thenReturn(pending);

        TableClient client = newClient();
        var result = Result.success(mock(Session.class));
        var firstAcquisition = client.createSession(Duration.ofSeconds(1));
        first.complete(result);
        assertThat(firstAcquisition.join()).isSameAs(result);
        client.createSession(Duration.ofSeconds(1));
        client.close();
        pending.complete(result);

        verify(pool, times(2)).startAcquireTimer();
        verify(firstTimer).close();
        verify(pendingTimer).close();
    }

    @Test
    public void cancellationReachesSdkFutureAndClosesAcquisitionTimer() {
        var timer = mock(YojTracer.Timer.class);
        when(pool.startAcquireTimer()).thenReturn(timer);
        var pending = new CompletableFuture<Result<Session>>();
        when(delegate.createSession(any())).thenReturn(pending);

        try (TableClient client = newClient()) {
            var acquisition = client.createSession(Duration.ofSeconds(1));
            assertThat(acquisition.cancel(false)).isTrue();
            assertThat(pending).isCancelled();
            verify(timer).close();
        }
    }

    @Test
    public void closeWaitsForSdkToReturnFutureButNotForSession() throws Exception {
        var timeout = Duration.ofSeconds(1);
        var pending = new CompletableFuture<Result<Session>>();
        var insideSdk = new CountDownLatch(1);
        var returnFuture = new CountDownLatch(1);
        when(delegate.createSession(timeout)).thenAnswer(invocation -> {
            insideSdk.countDown();
            assertThat(returnFuture.await(10, SECONDS)).isTrue();
            return pending;
        });

        when(pool.startAcquireTimer()).thenReturn(YojTracer.Timer.NONE);
        try (var client = newClient()) {
            var acquisition = CompletableFuture.supplyAsync(() -> client.createSession(timeout));
            try {
                assertThat(insideSdk.await(10, SECONDS)).isTrue();
                var closing = new CountDownLatch(1);
                var close = CompletableFuture.runAsync(() -> {
                    closing.countDown();
                    client.close();
                });
                assertThat(closing.await(10, SECONDS)).isTrue();
                assertThatExceptionOfType(TimeoutException.class).isThrownBy(() -> close.get(100, MILLISECONDS));

                returnFuture.countDown();
                assertThat(acquisition.get(10, SECONDS)).isSameAs(pending);
                close.get(10, SECONDS);
                assertThat(pending).isNotDone();
            } finally {
                returnFuture.countDown();
            }
        }
        verify(delegate).close();
    }

    @Test
    public void synchronousAcquisitionFailureSuppressesTimerFailure() {
        var sdkFailure = new IllegalStateException("Session creation failed");
        when(delegate.createSession(any())).thenThrow(sdkFailure);
        var timer = mock(YojTracer.Timer.class);
        when(pool.startAcquireTimer()).thenReturn(timer);
        var timerFailure = new IllegalStateException("Metrics failed");
        doThrow(timerFailure).when(timer).close();

        try (var client = newClient()) {
            assertThatIllegalStateException().isThrownBy(() -> client.createSession(Duration.ofSeconds(1)))
                    .isSameAs(sdkFailure);
            assertThat(sdkFailure.getSuppressed()).containsExactly(timerFailure);
            verify(timer).close();
        }
    }

    @Test
    public void successfulAcquisitionReturnsSessionWhenRecordingDurationFails() {
        var pending = new CompletableFuture<Result<Session>>();
        when(delegate.createSession(any())).thenReturn(pending);
        var timer = mock(YojTracer.Timer.class);
        when(pool.startAcquireTimer()).thenReturn(timer);
        doThrow(new IllegalStateException("Metrics failed")).when(timer).close();

        try (var client = newClient()) {
            var acquisition = client.createSession(Duration.ofSeconds(1));
            var session = mock(Session.class);
            pending.complete(Result.success(session));

            assertThat(acquisition).succeedsWithin(1, SECONDS).extracting(Result::getValue).isSameAs(session);
            verify(timer).close();
        }
    }

    private TableClient newClient() {
        var transport = mock(GrpcTransport.class);
        var builder = mock(TableClient.Builder.class, RETURNS_SELF);
        when(builder.build()).thenReturn(delegate);
        var settings = YdbRepository.Settings.builder()
                .metrics(YdbRepository.Settings.Metrics.builder().repositoryLabel("orders").tracer(tracer).build())
                .build();
        try (var tableClient = mockStatic(TableClient.class)) {
            tableClient.when(() -> TableClient.newClient(transport)).thenReturn(builder);
            return YojMeteredTableClient.newClient(YdbConfig.createForTesting("localhost", 2135, "test", "/test"),
                    settings, transport);
        }
    }
}
