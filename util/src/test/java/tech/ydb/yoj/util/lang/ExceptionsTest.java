package tech.ydb.yoj.util.lang;

import org.junit.Test;

import java.util.concurrent.ExecutionException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class ExceptionsTest {
    @Test
    public void closeAllContinuesAfterRepeatedErrorWithoutSelfSuppression() {
        var first = new AssertionError("First failure");
        var last = new IllegalStateException("Last failure");
        AutoCloseable broken = () -> {
            throw first;
        };
        AutoCloseable other = () -> {
            throw last;
        };

        assertThatThrownBy(() -> Exceptions.closeAll(broken, broken, other)).isSameAs(first);
        assertThat(first.getSuppressed()).containsExactly(last);
    }

    @Test
    public void normalCause() {
        RuntimeException e = new RuntimeException(new InterruptedException("yay, interrupts!"));
        assertThat(Exceptions.isOrCausedBy(e, InterruptedException.class)).isTrue();
    }

    @Test
    public void deepCause() {
        RuntimeException e = new RuntimeException(new ExecutionException(new InterruptedException("yay, interrupts!")));
        assertThat(Exceptions.isOrCausedBy(e, InterruptedException.class)).isTrue();
    }

    @Test
    public void self() {
        InterruptedException e = new InterruptedException("yay, interrupts!");
        assertThat(Exceptions.isOrCausedBy(e, InterruptedException.class)).isTrue();
    }

    @Test
    public void superclassCause() {
        IllegalArgumentException nfe = new NumberFormatException();
        RuntimeException b = new RuntimeException(nfe);

        assertThat(Exceptions.isOrCausedBy(b, IllegalArgumentException.class)).isTrue();
    }

    @Test
    public void noCause() {
        Exception e = new Exception("no interrupts");
        assertThat(Exceptions.isOrCausedBy(e, InterruptedException.class)).isFalse();
    }

    @Test
    public void causalLoop() {
        IllegalArgumentException a = new IllegalArgumentException();
        RuntimeException b = new RuntimeException(a);
        a.initCause(b);

        assertThat(Exceptions.isOrCausedBy(b, UnsupportedOperationException.class)).isFalse();
    }
}

