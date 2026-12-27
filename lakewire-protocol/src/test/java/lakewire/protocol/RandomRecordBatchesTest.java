package lakewire.protocol;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.ByteBuffer;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.MutableRecordBatch;
import org.junit.jupiter.api.Test;

class RandomRecordBatchesTest {

    @Test
    void sameSeedGivesSameBytes() {
        assertThat(new RandomRecordBatches(42L).batchBytes())
            .isEqualTo(new RandomRecordBatches(42L).batchBytes());
    }

    @Test
    void generatedBatchesAreLegalMagic2() {
        long seed = System.nanoTime();
        RandomRecordBatches generator = new RandomRecordBatches(seed);
        for (int i = 0; i < 200; i++) {
            byte[] bytes = generator.batchBytes();
            MutableRecordBatch batch = MemoryRecords.readableRecords(ByteBuffer.wrap(bytes))
                .batches().iterator().next();
            assertThat(batch.magic()).as("seed=%d batch=%d", seed, i).isEqualTo((byte) 2);
            assertThat(batch.sizeInBytes()).as("seed=%d batch=%d", seed, i).isEqualTo(bytes.length);
            batch.ensureValid();
        }
    }
}
