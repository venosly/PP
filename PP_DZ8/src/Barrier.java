public class Barrier {
    private final int parties;
    private int count;
    private int generation = 0;

    public Barrier(int parties) {
        if (parties <= 0) {
            throw new IllegalArgumentException("Parties must be positive");
        }
        this.parties = parties;
        this.count = parties;
    }

    public synchronized void await() throws InterruptedException {
        int currentGeneration = generation;
        count--;

        if (count == 0) {
            count = parties;
            generation++;
            notifyAll();
        } else {
            while (currentGeneration == generation) {
                wait();
            }
        }
    }
}
