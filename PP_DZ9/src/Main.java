import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class Main {
    public static void main(String[] args) throws InterruptedException {
        ExecutorService pool = Executors.newFixedThreadPool(2);

        Future<Integer> f = Future.apply(() -> {
            try {
                Thread.sleep(1500);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return 21 * 2;
        }, pool);

        System.out.println(f.isComplete());
        System.out.println(f.await());
        System.out.println(f.isComplete());

        pool.shutdown();
    }
}
