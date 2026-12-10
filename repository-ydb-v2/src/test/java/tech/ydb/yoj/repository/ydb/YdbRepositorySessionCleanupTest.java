package tech.ydb.yoj.repository.ydb;

import org.junit.Test;
import tech.ydb.core.grpc.GrpcTransport;
import tech.ydb.scheme.SchemeClient;
import tech.ydb.table.TableClient;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeoutException;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class YdbRepositorySessionCleanupTest {
    private final GrpcTransport transport = mock(GrpcTransport.class);
    private final YdbConfig config = YdbConfig.createForTesting("localhost", 2135, "test", "/test");
    private final YdbRepository.Settings settings = YdbRepository.Settings.builder().build();

    @Test
    public void failedMetricsInitializationClosesSdkPool() {
        var table = mock(TableClient.class);
        var failure = new IllegalStateException("Metrics failed");
        doThrow(failure).when(table).close();
        var builder = mock(TableClient.Builder.class, RETURNS_SELF);
        when(builder.build()).thenReturn(table);
        try (var sdk = mockStatic(TableClient.class); var metrics = mockStatic(SessionMetrics.class)) {
            sdk.when(() -> TableClient.newClient(transport)).thenReturn(builder);
            metrics.when(() -> SessionMetrics.init(any(), any())).thenThrow(failure);

            assertThatIllegalStateException().isThrownBy(() -> YojMeteredTableClient.newClient(config, settings, transport))
                    .isSameAs(failure);

            verify(table).close();
        }
    }

    @Test
    public void failureCreatingOtherClientsClosesTablePool() {
        var table = mock(TableClient.class);
        try (var metered = mockStatic(YojMeteredTableClient.class); var scheme = mockStatic(SchemeClient.class)) {
            metered.when(() -> YojMeteredTableClient.newClient(config, settings, transport)).thenReturn(table);
            scheme.when(() -> SchemeClient.newClient(transport)).thenThrow(new IllegalStateException("Scheme failed"));

            assertThatIllegalStateException().isThrownBy(() -> new SessionClient(config, settings, transport))
                    .withMessage("Scheme failed");

            verify(table).close();
        }
    }

    @Test
    public void firstAccessAfterShutdownCannotCreatePool() {
        var repository = new YdbRepository(config, settings, transport);

        repository.shutdown();

        try (var metered = mockStatic(YojMeteredTableClient.class)) {
            assertThatIllegalStateException().isThrownBy(repository::getSessionManager);
            metered.verifyNoInteractions();
        }
    }

    @Test
    public void repeatedShutdownClosesTransportOnce() {
        var repository = new YdbRepository(config, settings, transport);

        repository.shutdown();
        repository.shutdown();

        verify(transport).close();
    }

    @Test
    public void shutdownClosesClientBeingInitializedBeforeTransport() throws Exception {
        var repository = new YdbRepository(config, settings, transport);
        var initializing = new CompletableFuture<Void>();
        var shutdownStarted = new CountDownLatch(1);
        var shutdown = initializing.thenRunAsync(() -> {
            shutdownStarted.countDown();
            repository.shutdown();
        });

        try (var clients = mockConstruction(SessionClient.class, (client, context) -> {
            initializing.complete(null);
            assertThat(shutdownStarted.await(10, SECONDS)).isTrue();
            assertThatExceptionOfType(TimeoutException.class).isThrownBy(() -> shutdown.get(100, MILLISECONDS));
        })) {
            repository.getSessionManager();
            shutdown.get(10, SECONDS);

            var client = clients.constructed().get(0);
            var order = inOrder(client, transport);
            order.verify(client).close();
            order.verify(transport).close();
        }
    }
}
