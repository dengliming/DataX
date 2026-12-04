package com.alibaba.datax.plugin.writer.oceanbasev10writer.task;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.util.Configuration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class AbstractInsertTaskTest {
    private final ConcurrentTableWriterTask owner = mock(ConcurrentTableWriterTask.class);
    private final BlockingQueue<List<Record>> queue = spy(new LinkedBlockingQueue<List<Record>>());
    private final AbstractInsertTask worker = new AbstractInsertTask(0, queue, Configuration.newDefault(), null, owner, null) {
        @Override
        protected void initConnHolder() {
        }

        @Override
        protected void write(List<Record> records) {
            fail("No records were enqueued");
        }
    };

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void pollInterruptReportsFailureOnlyWhileRunning(boolean stopRequested) throws Exception {
        CountDownLatch polling = new CountDownLatch(1);
        doAnswer(call -> {
            polling.countDown();
            return queue.take();
        }).when(queue).poll(anyLong(), any(TimeUnit.class));
        FutureTask<Boolean> result = new FutureTask<>(() -> {
            worker.run();
            return Thread.currentThread().isInterrupted();
        });
        Thread thread = new Thread(result);
        thread.start();
        try {
            assertTrue(polling.await(5, TimeUnit.SECONDS));
            if (stopRequested) {
                worker.setStop();
            }
        } finally {
            thread.interrupt();
        }
        assertTrue(result.get(5, TimeUnit.SECONDS));
        verify(owner, times(stopRequested ? 0 : 1)).reportWorkerFailure(isA(InterruptedException.class));
    }

    @Test
    void interruptedRetryPreservesInterruptAndCause() {
        Thread.currentThread().interrupt();
        try {
            CancellationException failure = assertThrows(CancellationException.class, () -> worker.awaitRetry(1000));
            assertTrue(failure.getCause() instanceof InterruptedException);
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
    }
}
