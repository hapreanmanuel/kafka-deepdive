package deepdive.settlement;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Stands for the settlement service's process being killed: no shutdown code runs, nothing more
 * reaches Kafka or the database. {@link #wrap} puts the instance's consumer behind a proxy; after
 * {@link #now()}, every call to it fails, except {@code wakeup()} and {@code close()}, which do
 * nothing. The first call after the crash, made by the polling thread, takes the real consumer
 * out of the group without committing anything new, as the broker would once a dead consumer's
 * session ran out (only faster). Payouts check {@link #happened()} to fail as well.
 */
final class Crash {

    /** What every call into a crashed instance gets. */
    static final class ProcessKilled extends RuntimeException {
        ProcessKilled() {
            super("the process was killed");
        }
    }

    private volatile boolean happened;
    private final CountDownLatch left = new CountDownLatch(1);

    void now() {
        happened = true;
    }

    boolean happened() {
        return happened;
    }

    /** Waits until the crashed consumer is out of the group, so another instance can take over. */
    boolean awaitLeft(long timeout, TimeUnit unit) throws InterruptedException {
        return left.await(timeout, unit);
    }

    @SuppressWarnings("unchecked")
    <K, V> Consumer<K, V> wrap(Consumer<K, V> real) {
        InvocationHandler handler = new InvocationHandler() {
            private boolean gone;

            @Override
            public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
                if (happened) {
                    if (!gone && !method.getName().equals("wakeup")) {
                        leaveWithoutCommitting(real);
                        gone = true;
                        left.countDown();
                    }
                    if (method.getName().equals("wakeup") || method.getName().equals("close")) {
                        return null;
                    }
                    throw new ProcessKilled();
                }
                try {
                    return method.invoke(real, args);
                } catch (InvocationTargetException e) {
                    throw e.getCause();
                }
            }
        };
        return (Consumer<K, V>) Proxy.newProxyInstance(Consumer.class.getClassLoader(),
                new Class<?>[]{Consumer.class}, handler);
    }

    /**
     * Closing a consumer leaves the group at once, but with auto-commit on it also commits its
     * position. Moving the position back to the committed offsets first makes that commit change
     * nothing.
     */
    private static void leaveWithoutCommitting(Consumer<?, ?> real) {
        Set<TopicPartition> assigned = real.assignment();
        Map<TopicPartition, OffsetAndMetadata> committed = real.committed(assigned);
        for (TopicPartition partition : assigned) {
            OffsetAndMetadata offset = committed.get(partition);
            if (offset != null) {
                real.seek(partition, offset.offset());
            } else {
                real.seekToBeginning(Set.of(partition));
            }
        }
        real.close();
    }
}
