public class TaskPromise<T> implements Promise<T> {
    private final Object lock = new Object();
    private T value;
    private Throwable error;
    private boolean done = false;

    @Override
    public T get() throws InterruptedException {
        synchronized (lock) {
            while (!done) {
                lock.wait();
            }
            if (error != null) {
                throw new RuntimeException(error);
            }
            return value;
        }
    }

    @Override
    public void complete(T value) {
        synchronized (lock) {
            if (done) {
                throw new IllegalStateException("already completed");
            }
            this.value = value;
            this.done = true;
            lock.notifyAll();
        }
    }

    @Override
    public void fail(Throwable error) {
        synchronized (lock) {
            if (done) {
                throw new IllegalStateException("already completed");
            }
            this.error = error;
            this.done = true;
            lock.notifyAll();
        }
    }

    @Override
    public Future<T> toFuture() {
        return new FutureView<>(this);
    }

    private static final class FutureView<T> implements Future<T> {
        private final TaskPromise<T> promise;

        private FutureView(TaskPromise<T> promise) {
            this.promise = promise;
        }

        @Override
        public T await() throws InterruptedException {
            return promise.get();
        }

        @Override
        public boolean isComplete() {
            synchronized (promise.lock) {
                return promise.done;
            }
        }
    }
}
