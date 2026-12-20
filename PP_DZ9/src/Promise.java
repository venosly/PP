public interface Promise<T> {
    T get() throws InterruptedException;
    void complete(T value);
    void fail(Throwable error);
    Future<T> toFuture();
}
