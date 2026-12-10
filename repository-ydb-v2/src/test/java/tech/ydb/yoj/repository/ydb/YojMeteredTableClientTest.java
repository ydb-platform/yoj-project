package tech.ydb.yoj.repository.ydb;

import io.prometheus.client.Histogram;
import org.junit.Test;
import tech.ydb.core.Result;
import tech.ydb.core.grpc.GrpcTransport;
import tech.ydb.table.Session;
import tech.ydb.table.TableClient;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeoutException;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class YojMeteredTableClientTest {
    @Test
    public void closeWaitsForSdkToReturnFutureButNotForSession() throws Exception {
        var timeout = Duration.ofSeconds(1);
        var pending = new CompletableFuture<Result<Session>>();
        var delegate = mock(TableClient.class);
        var insideSdk = new CountDownLatch(1);
        var returnFuture = new CountDownLatch(1);
        when(delegate.createSession(timeout)).thenAnswer(invocation -> {
            insideSdk.countDown();
            assertThat(returnFuture.await(10, SECONDS)).isTrue();
            return pending;
        });

        var transport = mock(GrpcTransport.class);
        var builder = mock(TableClient.Builder.class, RETURNS_SELF);
        when(builder.build()).thenReturn(delegate);
        var settings = YdbRepository.Settings.builder().build();
        var config = YdbConfig.createForTesting("localhost", 2135, "test", "/test");
        try (var sdk = mockStatic(TableClient.class); var metrics = mockStatic(SessionMetrics.class)) {
            sdk.when(() -> TableClient.newClient(transport)).thenReturn(builder);
            try (var client = YojMeteredTableClient.newClient(config, settings, transport)) {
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
        }
        verify(delegate).close();
    }

    @Test
    public void successfulAcquisitionReturnsSessionWhenRecordingDurationFails() {
        var timeout = Duration.ofSeconds(1);
        var pending = new CompletableFuture<Result<Session>>();
        var delegate = mock(TableClient.class);
        when(delegate.createSession(timeout)).thenReturn(pending);

        var transport = mock(GrpcTransport.class);
        var builder = mock(TableClient.Builder.class, RETURNS_SELF);
        when(builder.build()).thenReturn(delegate);
        var settings = YdbRepository.Settings.builder().build();
        var config = YdbConfig.createForTesting("localhost", 2135, "test", "/test");
        var timer = mock(Histogram.Timer.class);
        when(timer.observeDuration()).thenThrow(new IllegalStateException("Metrics failed"));
        try (var sdk = mockStatic(TableClient.class); var metrics = mockStatic(SessionMetrics.class)) {
            sdk.when(() -> TableClient.newClient(transport)).thenReturn(builder);
            metrics.when(() -> SessionMetrics.acquireDurationSeconds(settings.metrics().repositoryLabel()))
                    .thenReturn(timer);

            try (var client = YojMeteredTableClient.newClient(config, settings, transport)) {
                var acquisition = client.createSession(timeout);
                var session = mock(Session.class);
                pending.complete(Result.success(session));

                assertThat(acquisition).succeedsWithin(1, SECONDS).extracting(Result::getValue).isSameAs(session);
                verify(timer).observeDuration();
            }
        }
    }
}
