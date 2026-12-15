import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

public class ParkingSemaphore {
    private final AtomicInteger permits;
    private final ConcurrentLinkedQueue<WaitNode> waiters = new ConcurrentLinkedQueue<>();

    private static final class WaitNode {
        final Thread thread;
        volatile boolean cancelled = false;

        WaitNode(Thread thread) {
            this.thread = thread;
        }
    }

    public ParkingSemaphore(int initialPermits) {
        if (initialPermits < 0) {
            throw new IllegalArgumentException("Permits count must be >= 0");
        }
        this.permits = new AtomicInteger(initialPermits);
    }

    public boolean tryAcquire() {
        while (true) {
            int current = permits.get();
            if (current <= 0) {
                return false;
            }
            if (permits.compareAndSet(current, current - 1)) {
                return true;
            }
        }
    }

    public void acquire() throws InterruptedException {
        if (Thread.interrupted()) {
            throw new InterruptedException();
        }

        //быстрый путь
        if (tryAcquire()) {
            return;
        }

        Thread currentThread = Thread.currentThread();
        WaitNode node = new WaitNode(currentThread);
        waiters.add(node);

        //повторная проверка после постановки в очередь
        if (tryAcquire()) {
            node.cancelled = true;
            waiters.remove(node);
            return;
        }

        while (true) {
            LockSupport.park(this);

            if (Thread.interrupted()) {
                node.cancelled = true;
                waiters.remove(node);
                if (tryAcquire()) {
                    Thread.currentThread().interrupt();
                    return;
                }
                throw new InterruptedException();
            }

            if (tryAcquire()) {
                waiters.remove(node);
                return;
            }
        }
    }

    public void release() {
        permits.incrementAndGet();

        //первый не отменённый поток в очереди
        while (true) {
            WaitNode next = waiters.poll();
            if (next == null) {
                return;
            }
            if (!next.cancelled) {
                LockSupport.unpark(next.thread);
                return;
            }
        }
    }

    public int availablePermits() {
        return permits.get();
    }
}
