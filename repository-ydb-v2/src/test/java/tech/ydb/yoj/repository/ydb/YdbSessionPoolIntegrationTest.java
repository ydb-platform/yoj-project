package tech.ydb.yoj.repository.ydb;

import org.junit.ClassRule;
import org.junit.Test;
import tech.ydb.yoj.repository.db.exception.QueryInterruptedException;

import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

public class YdbSessionPoolIntegrationTest {
    @ClassRule
    public static final YdbEnvAndTransportRule ydb = new YdbEnvAndTransportRule();

    @Test
    public void interruptedAcquisitionReturnsSessionToSingleSlotPool() {
        var config = ydb.getYdbConfig().withSessionPoolMin(1).withSessionPoolMax(1)
                .withSessionCreationTimeout(Duration.ofSeconds(10));
        for (var implementation : List.of(new QueryImplementation.TableService(), new QueryImplementation.QueryService())) {
            var settings = YdbRepository.Settings.builder().queryImplementation(implementation).build();
            try (var client = new SessionClient(config, settings, ydb.getGrpcTransport())) {
                var manager = client.getSessionManager();
                String sessionId;
                try (var held = manager.getSession()) {
                    sessionId = held.getId();
                    Thread.currentThread().interrupt();
                    try {
                        assertThatExceptionOfType(QueryInterruptedException.class).isThrownBy(manager::getSession);
                    } finally {
                        Thread.interrupted();
                    }
                }
                try (var next = manager.getSession()) {
                    assertThat(next.getId()).isEqualTo(sessionId);
                }
            }
        }
    }
}
