package com.asd.v12_2.bookmap;

import com.asd.v12_2.core.id.IdKeyCodec;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

final class BookmapIngressKeyingTest {

    @Test
    void idCodecIsStableForSendReplaceCancelIds() {
        String[] ids = {
                "123",
                "000123",
                "A-1",
                "order-42",
                "ZZZ",
                "1a2b3c",
                "999999999999"
        };
        IdKeyCodec.OrderKey key = new IdKeyCodec.OrderKey();
        for (String id : ids) {
            IdKeyCodec.hash(id, key);
            long k1 = key.key;
            int f1 = key.fingerprint;
            IdKeyCodec.hash(id, key);
            long k2 = key.key;
            int f2 = key.fingerprint;
            assertEquals(k1, k2, "key mismatch for id=" + id);
            assertEquals(f1, f2, "fingerprint mismatch for id=" + id);
        }
    }
}
