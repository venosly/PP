import java.util.concurrent.Executor;
import java.util.function.Supplier;

public interface Future<T> {
    T await() throws InterruptedException;
    boolean isComplete();

    static <T> Future<T> apply(Supplier<T> eval, Executor ex) {
        Promise<T> p = new TaskPromise<>();
        ex.execute(() -> {
            try {
                p.complete(eval.get());
            } catch (Throwable e) {
                p.fail(e);
            }
        });
        return p.toFuture();
    }
}
