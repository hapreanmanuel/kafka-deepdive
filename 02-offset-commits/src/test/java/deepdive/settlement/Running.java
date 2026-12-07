package deepdive.settlement;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/** One instance of the settlement service: its consumer's poll loop on a thread of its own. */
final class Running implements AutoCloseable {

    private final AutoCloseable service;
    private final ExecutorService thread = Executors.newSingleThreadExecutor();

    private <S extends Runnable & AutoCloseable> Running(S service) {
        this.service = service;
        thread.execute(() -> {
            try {
                service.run();
            } catch (Crash.ProcessKilled e) {
                // the poll loop of a crashed instance: its thread ends here
            }
        });
    }

    static <S extends Runnable & AutoCloseable> Running start(S service) {
        return new Running(service);
    }

    /** Stops the instance the way a deploy does: the service's own shutdown, then the thread ends. */
    @Override
    public void close() throws Exception {
        service.close();
        thread.shutdown();
        if (!thread.awaitTermination(20, TimeUnit.SECONDS)) {
            throw new IllegalStateException("The settlement service didn't stop within 20 seconds");
        }
    }
}
