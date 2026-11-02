package kadshare.transfer;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class DownloadSchedulerTest {
    private void assertFourSlotsReusable(DownloadScheduler scheduler) throws Exception {
        CountDownLatch entered = new CountDownLatch(4);
        CountDownLatch release = new CountDownLatch(1);
        List<Callable<Void>> tasks = new ArrayList<>();
        for (int index = 0; index < 4; index++) {
            tasks.add(() -> {
                entered.countDown();
                assertTrue(release.await(3, TimeUnit.SECONDS));
                return null;
            });
        }
        FutureTask<Void> call = new FutureTask<>(() -> {
            scheduler.run(tasks);
            return null;
        });
        Thread caller = Thread.ofVirtual().start(call);
        try {
            assertTrue(entered.await(3, TimeUnit.SECONDS));
        } finally {
            release.countDown();
        }
        call.get(5, TimeUnit.SECONDS);
        caller.join(3000);
        assertFalse(caller.isAlive());
    }
    @Test
    void limitsOneFileToFourConcurrentTasks() throws Exception {
        DownloadScheduler scheduler = new DownloadScheduler();
        CountDownLatch entered = new CountDownLatch(4);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger active = new AtomicInteger();
        AtomicInteger maximum = new AtomicInteger();
        AtomicInteger finished = new AtomicInteger();
        List<Callable<Void>> tasks = new ArrayList<>();
        for (int index = 0; index < 12; index++) {
            tasks.add(() -> {
                maximum.accumulateAndGet(active.incrementAndGet(), Math::max);
                entered.countDown();
                try {
                    assertTrue(release.await(3, TimeUnit.SECONDS));
                    finished.incrementAndGet();
                    return null;
                } finally {
                    active.decrementAndGet();
                }
            });
        }
        FutureTask<Void> call = new FutureTask<>(() -> {
            scheduler.run(tasks);
            return null;
        });
        Thread caller = Thread.ofVirtual().start(call);
        try {
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            assertEquals(4, active.get());
        } finally {
            release.countDown();
        }
        call.get(5, TimeUnit.SECONDS);
        caller.join(3000);
        assertEquals(4, maximum.get());
        assertEquals(12, finished.get());
    }

    @Test
    void sharesEightNodeSlotsAcrossConcurrentFiles() throws Exception {
        DownloadScheduler scheduler = new DownloadScheduler();
        CountDownLatch entered = new CountDownLatch(8);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger active = new AtomicInteger();
        AtomicInteger maximum = new AtomicInteger();
        AtomicInteger finished = new AtomicInteger();
        List<Callable<Void>> files = new ArrayList<>();
        for (int file = 0; file < 3; file++) {
            files.add(() -> {
                List<Callable<Void>> chunks = new ArrayList<>();
                for (int index = 0; index < 12; index++) {
                    chunks.add(() -> {
                        maximum.accumulateAndGet(active.incrementAndGet(), Math::max);
                        entered.countDown();
                        try {
                            assertTrue(release.await(3, TimeUnit.SECONDS));
                            finished.incrementAndGet();
                            return null;
                        } finally {
                            active.decrementAndGet();
                        }
                    });
                }
                scheduler.run(chunks);
                return null;
            });
        }
        try (var callers = Executors.newVirtualThreadPerTaskExecutor()) {
            List<java.util.concurrent.Future<Void>> results = new ArrayList<>();
            for (Callable<Void> file : files) {
                results.add(callers.submit(file));
            }
            try {
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                assertEquals(8, active.get());
            } finally {
                release.countDown();
            }
            for (var result : results) {
                result.get(5, TimeUnit.SECONDS);
            }
        }
        assertEquals(8, maximum.get());
        assertEquals(36, finished.get());
    }

    @Test
    void failureInterruptsOtherWorkersAndReturnsAllPermitsBeforeThrowing() throws Exception {
        DownloadScheduler scheduler = new DownloadScheduler(4, 4);
        CountDownLatch othersEntered = new CountDownLatch(3);
        CountDownLatch cleaned = new CountDownLatch(3);
        List<Callable<Void>> tasks = new ArrayList<>();
        tasks.add(() -> {
            assertTrue(othersEntered.await(3, TimeUnit.SECONDS));
            throw new IOException("chunk failed");
        });
        for (int index = 0; index < 3; index++) {
            tasks.add(() -> {
                othersEntered.countDown();
                try {
                    new CountDownLatch(1).await();
                    return null;
                } finally {
                    cleaned.countDown();
                }
            });
        }
        assertEquals("chunk failed", assertThrows(IOException.class, () -> scheduler.run(tasks)).getMessage());
        assertEquals(0, cleaned.getCount());
        assertFourSlotsReusable(scheduler);
        AtomicInteger subsequent = new AtomicInteger();
        scheduler.run(java.util.stream.IntStream.range(0, 12)
                .mapToObj(index -> (Callable<Void>) () -> {
                    subsequent.incrementAndGet();
                    return null;
                }).toList());
        assertEquals(12, subsequent.get());
    }

    @Test
    void interruptedCoordinatorWaitsForCleanupAndRestoresInterruptFlag() throws Exception {
        DownloadScheduler scheduler = new DownloadScheduler(4, 4);
        CountDownLatch entered = new CountDownLatch(4);
        CountDownLatch cleaned = new CountDownLatch(4);
        AtomicBoolean interruptRestored = new AtomicBoolean();
        List<Callable<Void>> tasks = new ArrayList<>();
        for (int index = 0; index < 4; index++) {
            tasks.add(() -> {
                entered.countDown();
                try {
                    new CountDownLatch(1).await();
                    return null;
                } finally {
                    cleaned.countDown();
                }
            });
        }
        FutureTask<Void> call = new FutureTask<>(() -> {
            try {
                scheduler.run(tasks);
                return null;
            } catch (IOException exception) {
                interruptRestored.set(Thread.currentThread().isInterrupted());
                throw exception;
            }
        });
        Thread caller = Thread.ofVirtual().start(call);
        assertTrue(entered.await(3, TimeUnit.SECONDS));
        caller.interrupt();
        ExecutionException failure = assertThrows(ExecutionException.class, () -> call.get(5, TimeUnit.SECONDS));
        assertInstanceOf(InterruptedIOException.class, failure.getCause());
        caller.join(3000);
        assertEquals(0, cleaned.getCount());
        assertTrue(interruptRestored.get());
        assertFalse(caller.isAlive());
        assertFourSlotsReusable(scheduler);
    }
}
