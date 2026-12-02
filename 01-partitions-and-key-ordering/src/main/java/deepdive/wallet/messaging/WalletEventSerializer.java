package deepdive.wallet.messaging;

import deepdive.wallet.model.WalletEvent;
import org.apache.kafka.common.serialization.Serializer;
import tools.jackson.databind.json.JsonMapper;

/** Writes a wallet event as JSON bytes: the record's value on the topic. */
public class WalletEventSerializer implements Serializer<WalletEvent> {

    private static final JsonMapper JSON = JsonMapper.builder().build();

    @Override
    public byte[] serialize(String topic, WalletEvent event) {
        return event == null ? null : JSON.writeValueAsBytes(event);
    }
}
