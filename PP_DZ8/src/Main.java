public class Main {
    public static void main(String[] args) {
        int n = 4;
        Barrier barrier = new Barrier(n);

        Runnable worker = () -> {
            String name = Thread.currentThread().getName();
            try {
                System.out.println(name + " выполняет работу до барьера...");
                Thread.sleep((long) (Math.random() * 1000));

                System.out.println(name + " встал на барьер");
                barrier.await();

                System.out.println(name + " разблокирован и идёт дальше!");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        };

        for (int i = 0; i < n; i++) {
            new Thread(worker, "Поток-" + i).start();
        }
    }
}
