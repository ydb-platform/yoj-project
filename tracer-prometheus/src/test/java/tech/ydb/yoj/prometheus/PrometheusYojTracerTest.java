package tech.ydb.yoj.prometheus;

import io.prometheus.metrics.model.registry.PrometheusRegistry;
import io.prometheus.metrics.model.snapshots.ClassicHistogramBucket;
import io.prometheus.metrics.model.snapshots.CounterSnapshot;
import io.prometheus.metrics.model.snapshots.GaugeSnapshot;
import io.prometheus.metrics.model.snapshots.HistogramSnapshot;
import io.prometheus.metrics.model.snapshots.Labels;
import io.prometheus.metrics.model.snapshots.MetricSnapshot;
import io.prometheus.metrics.model.snapshots.MetricSnapshots;
import org.junit.Test;
import tech.ydb.yoj.tracer.YojTracer.SessionPoolStats;

import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatObject;
import static org.assertj.core.groups.Tuple.tuple;

public class PrometheusYojTracerTest {
    private static final SessionPoolStats POOL_STATS = SessionPoolStats.builder()
            .minSize(1)
            .maxSize(10)
            .idleCount(3)
            .acquiredCount(4)
            .pendingAcquireCount(5)
            .acquiredTotal(6)
            .releasedTotal(7)
            .requestedTotal(8)
            .createdTotal(9)
            .failedTotal(10)
            .deletedTotal(11)
            .build();

    private final PrometheusRegistry registry = new PrometheusRegistry();
    private final PrometheusYojTracer tracer = PrometheusYojTracer.forRegistry(registry);

    @Test
    public void transactionMetricNamesLabelsAndValuesArePreserved() {
        tracer.startTotalDurationTimer("orders").close();
        tracer.startAttemptDurationTimer("orders").close();
        tracer.observeAttempts("orders", 3);
        tracer.onCommit("orders");
        tracer.onRollback("orders", new IllegalStateException("business logic failed"));
        tracer.onDryRun("orders");
        tracer.onFailure("orders", new IllegalStateException("retries exhausted"));
        tracer.onRetry("orders", new IllegalStateException("retry"));

        MetricSnapshots scrape = registry.scrape();
        var results = (CounterSnapshot) metric(scrape, "tx_result");
        assertThat(results.getDataPoints()).hasSize(4).allSatisfy(point -> {
            assertThat(point.getLabels().get("tx_name")).isEqualTo("orders");
            assertThat(point.getValue()).isEqualTo(1);
        });
        assertThat(results.getDataPoints()).extracting(point -> point.getLabels().get("result"))
                .containsExactlyInAnyOrder("commit", "rollback", "dry_run", "fail");
        var retries = (CounterSnapshot) metric(scrape, "tx_retries");
        assertThat(retries.getDataPoints()).singleElement().satisfies(point -> {
            assertThatObject(point.getLabels()).isEqualTo(Labels.of("tx_name", "orders", "reason", "IllegalState"));
            assertThat(point.getValue()).isEqualTo(1);
        });
        for (String name : new String[]{"tx_total_duration_seconds", "tx_attempt_duration_seconds"}) {
            var histogram = (HistogramSnapshot) metric(scrape, name);
            assertThat(histogram.getDataPoints()).singleElement().satisfies(point -> {
                assertThatObject(point.getLabels()).isEqualTo(Labels.of("tx_name", "orders"));
                assertThat(point.getCount()).isEqualTo(1);
                assertThat(point.getSum()).isNotNegative();
                assertThat(point.getNativeSchema()).isEqualTo(HistogramSnapshot.CLASSIC_HISTOGRAM);
                assertThat(point.getClassicBuckets()).extracting(ClassicHistogramBucket::getUpperBound)
                        .containsExactly(.001, .0025, .005, .0075, .01, .025, .05, .075, .1, .25, .5, .75,
                                1.0, 2.5, 5.0, 7.5, 10.0, 25.0, 50.0, 75.0, 100.0, Double.POSITIVE_INFINITY);
            });
        }
        var attempts = (HistogramSnapshot) metric(scrape, "tx_attempts");
        assertThat(attempts.getDataPoints()).singleElement().satisfies(point -> {
            assertThatObject(point.getLabels()).isEqualTo(Labels.of("tx_name", "orders"));
            assertThat(point.getCount()).isEqualTo(1);
            assertThat(point.getSum()).isEqualTo(3);
        });
    }

    @Test
    public void customRegistriesAreIsolatedAndShareOneTracerEach() {
        assertThat(PrometheusYojTracer.forRegistry(registry)).isSameAs(tracer);
        var otherRegistry = new PrometheusRegistry();
        var otherTracer = PrometheusYojTracer.forRegistry(otherRegistry);
        tracer.onCommit("orders");
        otherTracer.onCommit("billing");

        assertThat(metric(registry.scrape(), "tx_result").getDataPoints())
                .singleElement().satisfies(point -> assertThat(point.getLabels().get("tx_name")).isEqualTo("orders"));
        assertThat(metric(otherRegistry.scrape(), "tx_result").getDataPoints())
                .singleElement().satisfies(point -> assertThat(point.getLabels().get("tx_name")).isEqualTo("billing"));
    }

    @Test
    public void poolCloseRemovesMetricsAndStopsReadingSupplier() {
        var reads = new AtomicInteger();
        var pool = tracer.registerSessionPool("orders", () -> {
            reads.incrementAndGet();
            return POOL_STATS;
        });
        pool.startAcquireTimer().close();

        MetricSnapshots scrape = registry.scrape();
        var settings = (GaugeSnapshot) metric(scrape, "ydb_session_manager_pool_settings");
        assertThat(settings.getDataPoints()).hasSize(2).allSatisfy(point ->
                assertThat(point.getLabels().get("repository")).isEqualTo("orders"));
        assertThat(settings.getDataPoints()).extracting(point -> point.getLabels().get("type"),
                GaugeSnapshot.GaugeDataPointSnapshot::getValue)
                .containsExactlyInAnyOrder(tuple("min_size", 1.0),
                        tuple("max_size", 10.0));
        var counters = (CounterSnapshot) metric(scrape, "ydb_session_manager_pool_counters");
        assertThat(counters.getDataPoints()).hasSize(6).allSatisfy(point ->
                assertThat(point.getLabels().get("repository")).isEqualTo("orders"));
        assertThat(counters.getDataPoints()).extracting(point -> point.getLabels().get("type"),
                CounterSnapshot.CounterDataPointSnapshot::getValue).containsExactlyInAnyOrder(
                        tuple("acquired_total", 6.0),
                        tuple("released_total", 7.0),
                        tuple("requested_total", 8.0),
                        tuple("created_total", 9.0),
                        tuple("failed_total", 10.0),
                        tuple("deleted_total", 11.0));
        var legacy = (GaugeSnapshot) metric(scrape, "ydb_session_manager_pool_stats");
        assertThat(legacy.getDataPoints()).extracting(point -> point.getLabels().get("type"),
                GaugeSnapshot.GaugeDataPointSnapshot::getValue).containsExactlyInAnyOrder(
                        tuple("idle_count", 3.0),
                        tuple("acquired_count", 4.0),
                        tuple("pending_acquire_count", 5.0));
        var duration = (HistogramSnapshot) metric(scrape, "ydb_session_manager_pool_acquire_duration_seconds");
        assertThat(duration.getDataPoints()).singleElement().satisfies(point -> {
            assertThatObject(point.getLabels()).isEqualTo(Labels.of("repository", "orders"));
            assertThat(point.getCount()).isEqualTo(1);
        });

        int readsBeforeClose = reads.get();
        pool.close();
        pool.close();
        assertThat(registry.scrape().stream().flatMap(metric -> metric.getDataPoints().stream())).isEmpty();
        assertThat(reads).hasValue(readsBeforeClose);
    }

    @Test
    public void legacyGaugesFollowTheLastRegistrationUntilItCloses() {
        var archive = tracer.registerSessionPool("archive", () -> POOL_STATS);
        var billing = tracer.registerSessionPool("billing", () -> POOL_STATS);
        var orders = tracer.registerSessionPool("orders", () -> POOL_STATS);
        var replacementStats = SessionPoolStats.builder().maxSize(10).idleCount(8).build();
        var replacement = tracer.registerSessionPool("orders", () -> replacementStats);

        orders.close();
        archive.close();
        var scrape = registry.scrape();
        assertThat(metric(scrape, "ydb_session_manager_pool_settings").getDataPoints()).hasSize(4);
        var legacy = (GaugeSnapshot) metric(scrape, "ydb_session_manager_pool_stats");
        assertThat(legacy.getDataPoints()).filteredOn(point -> point.getLabels().get("type").equals("idle_count"))
                .singleElement().satisfies(point -> assertThat(point.getValue()).isEqualTo(8));

        replacement.close();
        scrape = registry.scrape();
        assertThat(metric(scrape, "ydb_session_manager_pool_stats").getDataPoints()).isEmpty();
        assertThat(metric(scrape, "ydb_session_manager_pool_settings").getDataPoints()).hasSize(2).allSatisfy(point ->
                assertThat(point.getLabels().get("repository")).isEqualTo("billing"));

        billing.close();
        assertThat(registry.scrape().stream().flatMap(metric -> metric.getDataPoints().stream())).isEmpty();
    }

    @Test
    public void lateAcquisitionsCannotRecreateClosedPoolMetricsOrUpdateReplacement() {
        var oldPool = tracer.registerSessionPool("orders", () -> POOL_STATS);
        var pendingTimer = oldPool.startAcquireTimer();
        var lateTimer = oldPool.startAcquireTimer();
        oldPool.close();
        oldPool.startAcquireTimer().close();
        pendingTimer.close();
        assertThat(registry.scrape().stream().flatMap(metric -> metric.getDataPoints().stream())).isEmpty();

        var replacement = tracer.registerSessionPool("orders", () -> POOL_STATS);
        lateTimer.close();
        oldPool.startAcquireTimer().close();
        assertThat(metric(registry.scrape(), "ydb_session_manager_pool_acquire_duration_seconds").getDataPoints()).isEmpty();
        replacement.startAcquireTimer().close();
        var duration = (HistogramSnapshot) metric(registry.scrape(), "ydb_session_manager_pool_acquire_duration_seconds");
        assertThat(duration.getDataPoints()).singleElement().satisfies(point -> assertThat(point.getCount()).isEqualTo(1));
        replacement.close();
    }

    private static MetricSnapshot metric(MetricSnapshots snapshots, String name) {
        return snapshots.stream().filter(metric -> metric.getMetadata().getName().equals(name)).findFirst().orElseThrow();
    }
}
