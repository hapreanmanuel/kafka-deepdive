package deepdive.settlement;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.common.TopicPartition;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;

/**
 * Records what rebalances do to one instance, seen from inside its consumer. {@link #wrap} puts
 * the instance's consumer behind a proxy that forwards every call; when the service subscribes,
 * the proxy adds a rebalance listener of its own around the service's listener (if any), which
 * logs every callback before passing it on. The service's code is unchanged.
 */
final class WatchedConsumer {

    /** One rebalance callback: which partitions (by number) were revoked, assigned or lost. */
    record Event(String kind, Set<Integer> partitions) {
        @Override
        public String toString() {
            return kind + " " + partitions;
        }
    }

    private final String name;
    private final List<Event> events = new CopyOnWriteArrayList<>();

    WatchedConsumer(String name) {
        this.name = name;
    }

    String name() {
        return name;
    }

    /** Every callback so far, in order. */
    List<Event> events() {
        return List.copyOf(events);
    }

    /** How many rebalances this instance has completed: one per assignment callback. */
    long rebalances() {
        return events.stream().filter(e -> e.kind().equals("assigned")).count();
    }

    /** The partitions this instance owns now, according to its callbacks. */
    Set<Integer> owned() {
        Set<Integer> owned = new TreeSet<>();
        for (Event event : events) {
            if (event.kind().equals("assigned")) {
                owned.addAll(event.partitions());
            } else {
                owned.removeAll(event.partitions());
            }
        }
        return owned;
    }

    /** Every partition taken away from this instance (revoked or lost) since the given event index. */
    Set<Integer> takenAwaySince(int fromEvent) {
        return events.subList(fromEvent, events.size()).stream()
                .filter(e -> !e.kind().equals("assigned"))
                .flatMap(e -> e.partitions().stream())
                .collect(Collectors.toCollection(TreeSet::new));
    }

    @SuppressWarnings("unchecked")
    <K, V> Consumer<K, V> wrap(Consumer<K, V> real) {
        InvocationHandler handler = (proxy, method, args) -> {
            if (method.getName().equals("subscribe") && args.length >= 1 && args[0] instanceof Collection<?> topics) {
                ConsumerRebalanceListener service = args.length == 2 ? (ConsumerRebalanceListener) args[1] : null;
                real.subscribe((Collection<String>) topics, recording(service));
                return null;
            }
            try {
                return method.invoke(real, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        };
        return (Consumer<K, V>) Proxy.newProxyInstance(Consumer.class.getClassLoader(),
                new Class<?>[]{Consumer.class}, handler);
    }

    private ConsumerRebalanceListener recording(ConsumerRebalanceListener service) {
        return new ConsumerRebalanceListener() {
            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                record("revoked", partitions);
                if (service != null) {
                    service.onPartitionsRevoked(partitions);
                }
            }

            @Override
            public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                record("assigned", partitions);
                if (service != null) {
                    service.onPartitionsAssigned(partitions);
                }
            }

            @Override
            public void onPartitionsLost(Collection<TopicPartition> partitions) {
                record("lost", partitions);
                if (service != null) {
                    service.onPartitionsLost(partitions);
                }
            }
        };
    }

    private void record(String kind, Collection<TopicPartition> partitions) {
        events.add(new Event(kind, partitions.stream().map(TopicPartition::partition)
                .collect(Collectors.toCollection(TreeSet::new))));
    }
}
