public class Main {
    public static void main(String[] args) {
        ParkingSemaphore semaphore = new ParkingSemaphore(2);

        Runnable task = () -> {
            String name = Thread.currentThread().getName();
            try {
                System.out.println(name + " ждет разрешение...");
                semaphore.acquire();
                System.out.println(name + " вошел в критическую секцию (осталось: "
                        + semaphore.availablePermits() + ")");
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                System.out.println(name + " прерван");
            } finally {
                System.out.println(name + " освобождает разрешение");
                semaphore.release();
            }
        };

        for (int i = 1; i <= 5; i++) {
            new Thread(task, "Worker-" + i).start();
        }
    }
}
