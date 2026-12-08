package tech.ydb.yoj.repository.db;

import com.google.common.base.Stopwatch;
import lombok.Getter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tech.ydb.yoj.repository.db.exception.OptimisticLockException;
import tech.ydb.yoj.util.lang.Interrupts;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;

final class TxImpl implements Tx {
    private static final Logger log = LoggerFactory.getLogger(TxImpl.class);

    @Getter
    private final String name;
    @Getter
    private final RepositoryTransaction repositoryTransaction;
    private final List<Runnable> deferredAfterCommit = new ArrayList<>();

    private final List<Runnable> deferredFinally = new ArrayList<>();
    private final List<Runnable> deferredBeforeCommit = new ArrayList<>();
    private final boolean dryRun;
    private final boolean logStatementOnSuccess;

    public TxImpl(String name, RepositoryTransaction repositoryTransaction, TxOptions options) {
        this.name = name;
        this.repositoryTransaction = repositoryTransaction;
        this.dryRun = options.isDryRun();
        this.logStatementOnSuccess = options.isLogStatementOnSuccess();
    }

    <R> R run(Supplier<R> supplier) {
        R value;
        try {
            value = Current.runInTx(this, () -> runImpl(supplier));
        } catch (Exception e) {
            if (Interrupts.isInterruptException(e)) {
                Thread.currentThread().interrupt();
            }
            throw e;
        }

        if (!dryRun) {
            deferredAfterCommit.forEach(Runnable::run);
        }

        return value;
    }

    @Override
    public void defer(Runnable runnable) {
        deferredAfterCommit.add(runnable);
    }

    @Override
    public void deferFinally(Runnable runnable) {
        deferredFinally.add(runnable);
    }

    /**
     * Called in {@link StdTxManager} finally after all attempts
     */
    void runDeferredFinally() {
        deferredFinally.forEach(Runnable::run);
    }

    @Override
    public void deferBeforeCommit(Runnable runnable) {
        deferredBeforeCommit.add(runnable);
    }

    private <R> R runImpl(Supplier<R> supplier) {
        Stopwatch sw = Stopwatch.createStarted();
        R res;
        try {
            res = supplier.get();
            deferredBeforeCommit.forEach(Runnable::run);
        } catch (Throwable t) {
            doRollback(t, () -> String.format("[%s] runInTx(): Rollback as inconsistent with business exception %s%s",
                    sw, t, formatExecutionLogMultiline("! ")));
            logOutcome(t, () -> String.format("[%s] runInTx(): Rollback due to %s%s", sw, t, formatExecutionLogMultiline("! ")));
            throw t;
        }

        if (dryRun) {
            doRollback(null, () -> String.format("[%s] runInTx(): Rollback due to DRY-RUN mode", sw));
            logOutcome(null, () -> "[" + sw + "] runInTx(): Rollback due to DRY-RUN mode " + formatExecutionLogMultiline("# "));
            return res;
        }

        try {
            repositoryTransaction.commit();
        } catch (Throwable t) {
            logOutcome(t, () -> String.format("[%s] runInTx(): Commit failed due to %s%s", sw, t, formatExecutionLogMultiline("?! ")));
            throw t;
        }
        if (logStatementOnSuccess) {
            logOutcome(null, () -> "[" + sw + "] runInTx(): Commit " + formatExecutionLogMultiline(""));
        }
        return res;
    }

    private void doRollback(@Nullable Throwable cause, Supplier<String> businessExceptionLogMessage) {
        try {
            // Note that should we catch an InterruptedException from any place other than the transaction methods,
            // the transaction will remain in 'executed normally' state so the rollback call will go
            // validate everything, while we only wanted to interrupt quickly and drop all.
            repositoryTransaction.rollback();
        } catch (OptimisticLockException optimisticRollbackException) {
            if (cause == null || !Interrupts.isInterruptException(cause)) {
                logOutcome(optimisticRollbackException, businessExceptionLogMessage);
                throw optimisticRollbackException;
            }
        }
    }

    private static void logOutcome(@Nullable Throwable failure, Supplier<String> message) {
        try {
            if (log.isDebugEnabled()) {
                log.debug(message.get(), failure);
            }
        } catch (Throwable loggingFailure) {
            // A logging failure after commit must never cause the transaction to be retried.
            if (failure != null && loggingFailure != failure) {
                failure.addSuppressed(loggingFailure);
            }
        }
    }

    private String formatExecutionLogMultiline(String prefix) {
        return repositoryTransaction.getTransactionLocal().log().format(prefix);
    }
}
