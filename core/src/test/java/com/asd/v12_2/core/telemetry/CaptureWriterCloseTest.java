package com.asd.v12_2.core.telemetry;

import com.asd.v12_2.capture.CaptureFormat;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.concurrent.ArrayBlockingQueue;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

class CaptureWriterCloseTest {

    @Test
    void closeReturnsPromptlyWhenInterruptedWithQueuedBuffers() throws Exception {
        Path path = Files.createTempFile("capture-close", ".bin");
        CaptureWriter writer = new CaptureWriter(path, 64, 2);
        writer.writeMboAdd(1001L, 42, (byte) 1, 100, 10, 1_000L, 1L);
        writer.writeMboAdd(1002L, 43, (byte) 1, 101, 12, 2_000L, 2L);

        Thread writerThread = (Thread) getField(writer, "writerThread");
        @SuppressWarnings("unchecked")
        ArrayBlockingQueue<ByteBuffer> fullBuffers = (ArrayBlockingQueue<ByteBuffer>) getField(writer, "fullBuffers");
        @SuppressWarnings("unchecked")
        ArrayBlockingQueue<ByteBuffer> emptyBuffers = (ArrayBlockingQueue<ByteBuffer>) getField(writer, "emptyBuffers");

        writerThread.interrupt();
        if (fullBuffers.isEmpty()) {
            ByteBuffer buf = emptyBuffers.poll();
            if (buf == null) {
                buf = ByteBuffer.allocateDirect(64);
            }
            buf.clear();
            buf.limit(0);
            fullBuffers.offer(buf);
        }

        assertTimeoutPreemptively(Duration.ofSeconds(1), writer::close);

        assertTrue(Files.exists(path));
        assertTrue(Files.size(path) > 0L);
        try (FileChannel channel = FileChannel.open(path, StandardOpenOption.READ)) {
            MappedByteBuffer buf = channel.map(FileChannel.MapMode.READ_ONLY, 0, channel.size());
            int version = CaptureFormat.readHeader(buf);
            assertEquals(CaptureFormat.HEADER_VERSION, version);
        }
    }

    private static Object getField(Object target, String name) throws Exception {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(target);
    }
}
