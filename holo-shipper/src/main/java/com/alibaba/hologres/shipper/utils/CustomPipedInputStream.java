package com.alibaba.hologres.shipper.utils;

import java.io.IOException;
import java.io.PipedInputStream;

public class CustomPipedInputStream extends PipedInputStream {

    public static final int DEFAULT_PIPE_SIZE = 2 * 1024 * 1024;
    private final ProcessBar.Meter meter;
    private boolean inBulkRead = false;

    public CustomPipedInputStream(ProcessBar.Meter meter) {
        this(meter, DEFAULT_PIPE_SIZE);
    }

    public CustomPipedInputStream(ProcessBar.Meter meter, int pipeSize) {
        super(pipeSize);
        this.meter = meter;
    }

    @Override
    public synchronized int read() throws IOException {
        int data = super.read();
        if (!inBulkRead && data != -1 && meter != null) {
            meter.mark(1L);
        }
        return data;
    }

    @Override
    public synchronized int read(byte[] b, int off, int len) throws IOException {
        inBulkRead = true;
        try {
            int bytesRead = super.read(b, off, len);
            if (bytesRead > 0 && meter != null) {
                meter.mark(bytesRead);
            }
            return bytesRead;
        } finally {
            inBulkRead = false;
        }
    }
}
