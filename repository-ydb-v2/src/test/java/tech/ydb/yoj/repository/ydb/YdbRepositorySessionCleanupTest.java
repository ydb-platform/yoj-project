package tech.ydb.yoj.repository.ydb;

import org.junit.Test;
import tech.ydb.core.Result;
import tech.ydb.core.Status;
import tech.ydb.core.grpc.GrpcTransport;
import tech.ydb.proto.table.YdbTable;
import tech.ydb.scheme.SchemeClient;
import tech.ydb.table.Session;
import tech.ydb.table.TableClient;
import tech.ydb.table.query.DataQueryResult;
import tech.ydb.yoj.repository.db.IsolationLevel;
import tech.ydb.yoj.repository.db.TxOptions;
import tech.ydb.yoj.repository.test.sample.model.Complex;
import tech.ydb.yoj.repository.ydb.client.SessionManager;
import tech.ydb.yoj.repository.ydb.client.YdbSchemaOperations;

import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class YdbRepositorySessionCleanupTest {
    private final GrpcTransport transport = mock(GrpcTransport.class);
    private final YdbConfig config = YdbConfig.createForTesting("localhost", 2135, "test", "/test");
    private final YdbRepository.Settings settings = YdbRepository.Settings.builder().build();

    @Test
    public void successfulCommitReleasesSessionEvenIfFinalTransactionLoggingFails() {
        var repository = mock(TestYdbRepository.class);
        var manager = mock(SessionManager.class);
        var session = mock(Session.class);
        when(repository.getSessionManager()).thenReturn(manager);
        when(repository.getSchemaOperations()).thenReturn(mock(YdbSchemaOperations.class));
        when(manager.getSession()).thenReturn(session);
        var queryResult = YdbTable.ExecuteQueryResult.newBuilder()
                .setTxMeta(YdbTable.TransactionMeta.newBuilder().setId("tx-1"))
                .build();
        when(session.executeDataQuery(any(), any(), any(), any()))
                .thenReturn(CompletableFuture.completedFuture(Result.success(new DataQueryResult(queryResult))));
        when(session.commitTransaction(eq("tx-1"), any())).thenReturn(CompletableFuture.completedFuture(Status.SUCCESS));
        var tx = new TestYdbRepository.TestYdbRepositoryTransaction(
                repository, TxOptions.create(IsolationLevel.SERIALIZABLE_READ_WRITE).withImmediateWrites(true)
        );
        tx.complexes().save(new Complex(new Complex.Id(1, 1L, "c", Complex.Status.OK)));
        when(session.getId()).thenThrow(new IllegalStateException("Session ID unavailable"));

        tx.commit();

        verify(session).commitTransaction(eq("tx-1"), any());
        verify(session).close();
    }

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
}
