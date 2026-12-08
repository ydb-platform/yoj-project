package tech.ydb.yoj.repository.ydb;

import io.prometheus.client.Histogram;
import org.junit.Test;
import tech.ydb.core.Result;
import tech.ydb.core.grpc.GrpcTransport;
import tech.ydb.table.Session;
import tech.ydb.table.TableClient;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class YojMeteredTableClientTest {
    @Test
    public void cancellationReachesSdkFutureAndRecordsAcquireDuration() {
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
        try (var sdk = mockStatic(TableClient.class); var metrics = mockStatic(SessionMetrics.class)) {
            sdk.when(() -> TableClient.newClient(transport)).thenReturn(builder);
            metrics.when(() -> SessionMetrics.acquireDurationSeconds(settings.metrics().repositoryLabel()))
                    .thenReturn(timer);

            try (var client = YojMeteredTableClient.newClient(config, settings, transport)) {
                assertThat(client.createSession(timeout).cancel(false)).isTrue();
                assertThat(pending).isCancelled();
                verify(timer).observeDuration();
            }
        }
    }
}
