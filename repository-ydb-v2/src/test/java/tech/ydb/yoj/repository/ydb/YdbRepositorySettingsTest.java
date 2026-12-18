package tech.ydb.yoj.repository.ydb;

import org.junit.Test;
import tech.ydb.yoj.tracer.YojTracer;

import static org.assertj.core.api.Assertions.assertThat;

public class YdbRepositorySettingsTest {
    @Test
    public void sessionTracingIsDisabledByDefault() {
        assertThat(YdbRepository.Settings.builder().build().metrics().tracer()).isSameAs(YojTracer.NONE);
        assertThat(new YdbRepository.Settings.Metrics("orders").tracer()).isSameAs(YojTracer.NONE);
    }
}
