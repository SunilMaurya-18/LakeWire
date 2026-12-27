package lakewire.protocol;

import java.nio.ByteBuffer;
import java.util.SplittableRandom;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.MemoryRecordsBuilder;

/** Builds legal RecordBatch v2 payloads from a seed; include {@link #seed()} in failure messages. */
public final class RandomRecordBatches {

    private final long seed;
    private final SplittableRandom random;

    public RandomRecordBatches(long seed) {
        this.seed = seed;
        this.random = new SplittableRandom(seed);
    }

    public long seed() {
        return seed;
    }

    /** One magic-2 batch with 1 to 16 records of random keys (some null) and values. */
    public MemoryRecords batch() {
        int records = 1 + random.nextInt(16);
        long baseOffset = random.nextLong(1_000_000L);
        long timestamp = 1_700_000_000_000L + random.nextLong(1_000_000_000L);
        MemoryRecordsBuilder builder = MemoryRecords.builder(
            ByteBuffer.allocate(64 + records * 96), Compression.NONE, TimestampType.CREATE_TIME, baseOffset);
        for (int i = 0; i < records; i++) {
            byte[] key = random.nextInt(4) == 0 ? null : bytes(1 + random.nextInt(8));
            builder.append(timestamp + i, key, bytes(random.nextInt(48)));
        }
        return builder.build();
    }

    public byte[] batchBytes() {
        ByteBuffer buffer = batch().buffer();
        byte[] copy = new byte[buffer.remaining()];
        buffer.get(copy);
        return copy;
    }

    private byte[] bytes(int length) {
        byte[] out = new byte[length];
        for (int i = 0; i < length; i++) {
            out[i] = (byte) random.nextInt(256);
        }
        return out;
    }
}
