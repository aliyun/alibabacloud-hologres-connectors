package com.alibaba.hologres.shipper;

import com.alibaba.fastjson.JSONObject;
import com.alibaba.hologres.shipper.generic.AbstractDB;
import com.alibaba.hologres.shipper.generic.AbstractTable;
import com.alibaba.hologres.shipper.localstorage.LocalStorageDB;
import com.alibaba.hologres.shipper.localstorage.LocalStorageTable;
import com.alibaba.hologres.shipper.utils.CustomPipedInputStream;
import com.alibaba.hologres.shipper.utils.ProcessBar;
import com.alibaba.hologres.shipper.utils.TableInfo;
import com.alibaba.hologres.shipper.utils.TablesMeta;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PipedOutputStream;
import java.nio.file.Files;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class ShipperIOTest {

    @Rule
    public TemporaryFolder tempFolder = new TemporaryFolder();

    private static byte[] randomBytes(int size, long seed) {
        byte[] data = new byte[size];
        new Random(seed).nextBytes(data);
        return data;
    }

    @Test
    public void testLocalStorageTableBufferedRoundTrip() throws Exception {
        File dbDir = tempFolder.newFolder("db");
        LocalStorageTable table = new LocalStorageTable(dbDir.getAbsolutePath(), "public.big_tbl");
        byte[] shard0 = randomBytes(2 * 1024 * 1024 + 317, 42L);
        byte[] allData = randomBytes(1024 * 1024 + 19, 99L);

        table.writeTableData(new ByteArrayInputStream(shard0), 0, 4);
        File shardFile = table.getDataFile(0, 4);
        assertTrue(shardFile.exists());
        assertArrayEquals(shard0, Files.readAllBytes(shardFile.toPath()));

        ByteArrayOutputStream readBack = new ByteArrayOutputStream();
        table.readTableData(readBack, 0, 4);
        assertArrayEquals(shard0, readBack.toByteArray());

        LocalStorageTable allTable = new LocalStorageTable(dbDir.getAbsolutePath(), "public.all_tbl");
        allTable.writeTableData(new ByteArrayInputStream(allData), -1, -1);
        assertTrue(allTable.getDataFile(-1, -1).exists());
        ByteArrayOutputStream readAll = new ByteArrayOutputStream();
        allTable.readTableData(readAll, -1, -1);
        assertArrayEquals(allData, readAll.toByteArray());
    }

    @Test
    public void testLocalStorageTableDeletesPartialFileOnWriteError() throws Exception {
        File dbDir = tempFolder.newFolder("db_err");
        LocalStorageTable table = new LocalStorageTable(dbDir.getAbsolutePath(), "public.fail_tbl");
        InputStream failingStream = new InputStream() {
            private int emitted = 0;

            @Override
            public int read() throws IOException {
                if (emitted < 1024) {
                    emitted++;
                    return 'a';
                }
                throw new IOException("simulated read error");
            }
        };

        try {
            table.writeTableData(failingStream, 0, 2);
            fail("Expected IOException to be propagated");
        } catch (IOException expected) {
            assertTrue(expected.getMessage().contains("simulated read error"));
        }
        assertFalse("Partial data file should be deleted on failure", table.getDataFile(0, 2).exists());
    }

    @Test
    public void testCustomPipedInputStreamExactCounting() throws Exception {
        ProcessBar bar = new ProcessBar(1);
        bar.generateProcess("db", "public.t");
        ProcessBar.Meter meter = bar.getTableMeter("db", "public.t");

        byte[] payload = randomBytes(123456, 7L);
        PipedOutputStream pos = new PipedOutputStream();
        CustomPipedInputStream pis = new CustomPipedInputStream(meter);
        pis.connect(pos);

        Thread writer = new Thread(() -> {
            try (PipedOutputStream out = pos) {
                out.write(payload);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        });
        writer.start();

        ByteArrayOutputStream received = new ByteArrayOutputStream();
        int first = pis.read();
        assertTrue(first >= 0);
        received.write(first);
        byte[] buf = new byte[16384];
        int n;
        while ((n = pis.read(buf)) != -1) {
            received.write(buf, 0, n);
        }
        pis.close();
        writer.join();

        assertArrayEquals(payload, received.toByteArray());
        assertEquals(payload.length, meter.getCountValue());
    }

    @Test
    public void testProcessBarZeroGuards() {
        ProcessBar emptyBar = new ProcessBar(0);
        emptyBar.print();
        emptyBar.generateProcess("db", "public.t");
        ProcessBar.Meter meter = emptyBar.getTableMeter("db", "public.t");
        meter.mark(512L);
        assertTrue(meter.getSpeedSinceLast() >= 0L);
        emptyBar.print();
    }

    @Test
    public void testShipTableDataDirectToLocalAndMetering() throws Exception {
        File dbDir = tempFolder.newFolder("direct_db");
        LocalStorageTable sink = new LocalStorageTable(dbDir.getAbsolutePath(), "public.t1");
        byte[] shard0 = randomBytes(1500 * 1024 + 55, 11L);
        byte[] shard1 = randomBytes(500 * 1024 + 13, 22L);

        Map<Integer, Integer> batches = new HashMap<>();
        batches.put(0, 2);
        batches.put(2, 4);

        AbstractTable source = new StubTable(batches) {
            @Override
            public void readTableData(OutputStream os, int startShard, int endShard) throws Exception {
                try (OutputStream out = os) {
                    out.write(startShard == 0 ? shard0 : shard1);
                    out.flush();
                }
            }
        };

        ProcessBar bar = new ProcessBar(1);
        bar.generateProcess("db", "public.t1");
        ProcessBar.Meter meter = bar.getTableMeter("db", "public.t1");
        HoloDBShipper shipper = new HoloDBShipper("db", "db", bar);
        ExecutorService shardPool = Executors.newFixedThreadPool(2);
        try {
            shipper.shipTableData(source, sink, shardPool, "public.t1", meter);
        } finally {
            shardPool.shutdownNow();
        }

        assertArrayEquals(shard0, Files.readAllBytes(sink.getDataFile(0, 2).toPath()));
        assertArrayEquals(shard1, Files.readAllBytes(sink.getDataFile(2, 4).toPath()));
        assertEquals(shard0.length + shard1.length, meter.getCountValue());
        assertEquals(0, meter.getParallelNum());
    }

    @Test
    public void testShipTableDataDirectToLocalPropagatesErrorAndDeletesPartialFile() throws Exception {
        File dbDir = tempFolder.newFolder("direct_err_db");
        LocalStorageTable sink = new LocalStorageTable(dbDir.getAbsolutePath(), "public.t_err");
        AbstractTable source = new StubTable(Collections.singletonMap(0, 4)) {
            @Override
            public void readTableData(OutputStream os, int startShard, int endShard) throws Exception {
                try {
                    os.write(new byte[4096]);
                    throw new IOException("connection reset");
                } finally {
                    os.close();
                }
            }
        };

        ProcessBar bar = new ProcessBar(1);
        bar.generateProcess("db", "public.t_err");
        HoloDBShipper shipper = new HoloDBShipper("db", "db", bar);
        ExecutorService shardPool = Executors.newFixedThreadPool(1);
        try {
            shipper.shipTableData(source, sink, shardPool, "public.t_err", bar.getTableMeter("db", "public.t_err"));
            fail("Expected exception to be thrown");
        } catch (IOException expected) {
            assertTrue(expected.getMessage().contains("connection reset"));
        } finally {
            shardPool.shutdownNow();
        }

        assertFalse(sink.getDataFile(0, 4).exists());
    }

    @Test
    public void testShipTableDataViaPipePropagatesExportAndImportErrors() throws Exception {
        byte[] payload = randomBytes(512 * 1024 + 7, 33L);
        ByteArrayOutputStream sinkCaptured = new ByteArrayOutputStream();

        AbstractTable okSource = new StubTable(Collections.singletonMap(0, 1)) {
            @Override
            public void readTableData(OutputStream os, int startShard, int endShard) throws Exception {
                try (OutputStream out = os) {
                    out.write(payload);
                    out.flush();
                }
            }
        };
        AbstractTable okSink = new StubTable(Collections.emptyMap()) {
            @Override
            public void writeTableData(InputStream is, int startShard, int endShard) throws Exception {
                try (InputStream in = is) {
                    byte[] buf = new byte[8192];
                    int n;
                    while ((n = in.read(buf)) != -1) {
                        sinkCaptured.write(buf, 0, n);
                    }
                }
            }
        };

        ProcessBar bar = new ProcessBar(1);
        bar.generateProcess("db", "public.pipe_ok");
        ProcessBar.Meter meter = bar.getTableMeter("db", "public.pipe_ok");
        HoloDBShipper shipper = new HoloDBShipper("db", "db", bar);
        ExecutorService shardPool = Executors.newFixedThreadPool(2);
        try {
            shipper.shipTableData(okSource, okSink, shardPool, "public.pipe_ok", meter);
            assertArrayEquals(payload, sinkCaptured.toByteArray());
            assertEquals(payload.length, meter.getCountValue());

            AbstractTable failSource = new StubTable(Collections.singletonMap(0, 1)) {
                @Override
                public void readTableData(OutputStream os, int startShard, int endShard) throws Exception {
                    try {
                        os.write(1);
                        throw new IOException("export boom");
                    } finally {
                        os.close();
                    }
                }
            };
            try {
                shipper.shipTableData(failSource, okSink, shardPool, "public.pipe_fail_src", meter);
                fail("Expected export exception");
            } catch (IOException expected) {
                assertTrue(expected.getMessage().contains("export boom"));
            }

            AbstractTable failSink = new StubTable(Collections.emptyMap()) {
                @Override
                public void writeTableData(InputStream is, int startShard, int endShard) throws Exception {
                    try {
                        is.read();
                        throw new IOException("import boom");
                    } finally {
                        is.close();
                    }
                }
            };
            try {
                shipper.shipTableData(okSource, failSink, shardPool, "public.pipe_fail_dst", meter);
                fail("Expected import exception");
            } catch (IOException expected) {
                boolean matched = expected.getMessage() != null && expected.getMessage().contains("import boom");
                for (Throwable sup : expected.getSuppressed()) {
                    if (sup.getMessage() != null && sup.getMessage().contains("import boom")) {
                        matched = true;
                    }
                }
                assertTrue("Expected import boom in exception or suppressed", matched);
            }
        } finally {
            shardPool.shutdownNow();
        }
    }

    @Test
    public void testShipTablesRetriesWithoutRecreatingDdlAndTracksFailures() throws Exception {
        File dbDir = tempFolder.newFolder("retry_db");
        AtomicInteger ddlCount = new AtomicInteger(0);
        AtomicInteger transientAttempts = new AtomicInteger(0);
        byte[] expectedBytes = "1,hello\n2,world\n".getBytes("UTF-8");

        AbstractDB sourceDb = new StubDB() {
            @Override
            public AbstractTable getTable(String tableName) {
                return new StubTable(Collections.singletonMap(0, 1)) {
                    @Override
                    public String getTableDDL() {
                        ddlCount.incrementAndGet();
                        return "BEGIN;\nCREATE TABLE " + tableName + " (id int, v text);\nEND;\n";
                    }

                    @Override
                    public void readTableData(OutputStream os, int startShard, int endShard) throws Exception {
                        try {
                            if ("public.transient".equals(tableName)) {
                                if (transientAttempts.incrementAndGet() == 1) {
                                    os.write("partial".getBytes("UTF-8"));
                                    throw new IOException("transient glitch");
                                }
                                os.write(expectedBytes);
                                os.flush();
                            } else {
                                throw new IOException("permanent failure");
                            }
                        } finally {
                            os.close();
                        }
                    }
                };
            }
        };

        LocalStorageDB sinkDb = new LocalStorageDB(dbDir.getAbsolutePath(), "db");
        ProcessBar bar = new ProcessBar(2);
        HoloDBShipper shipper = new HoloDBShipper("db", "db", bar);
        shipper.setSource(sourceDb);
        shipper.setSink(sinkDb);

        TablesMeta meta = new TablesMeta();
        TableInfo t1 = new TableInfo();
        t1.schemaName = "public";
        t1.tableName = "transient";
        t1.isPartitioned = false;
        t1.isForeign = false;
        t1.isView = false;
        TableInfo t2 = new TableInfo();
        t2.schemaName = "public";
        t2.tableName = "perm_fail";
        t2.isPartitioned = false;
        t2.isForeign = false;
        t2.isView = false;
        meta.tableInfoList = java.util.Arrays.asList(t1, t2);
        shipper.setTableListMeta(meta, Collections.emptyMap(), Collections.emptyMap());

        ExecutorService tablePool = Executors.newFixedThreadPool(2);
        ExecutorService shardPool = Executors.newFixedThreadPool(2);
        List<String> failed;
        try {
            failed = shipper.shipTables(false, false, java.util.Arrays.asList("public.transient", "public.perm_fail"), tablePool, shardPool, true);
        } finally {
            tablePool.shutdownNow();
            shardPool.shutdownNow();
        }

        assertEquals(Collections.singletonList("public.perm_fail"), failed);
        assertEquals("DDL should be fetched only once per table across retries", 2, ddlCount.get());
        assertEquals(2, transientAttempts.get());

        LocalStorageTable transientSink = new LocalStorageTable(dbDir.getAbsolutePath(), "public.transient");
        assertArrayEquals(expectedBytes, Files.readAllBytes(transientSink.getDataFile(0, 1).toPath()));
        LocalStorageTable permFailSink = new LocalStorageTable(dbDir.getAbsolutePath(), "public.perm_fail");
        assertFalse(permFailSink.getDataFile(0, 1).exists());
    }

    private abstract static class StubTable extends AbstractTable {
        private final Map<Integer, Integer> batches;

        StubTable(Map<Integer, Integer> batches) {
            this.batches = batches;
        }

        @Override
        public String getTableDDL() {
            return "";
        }

        @Override
        public void setTableDDL(String DDLInfo) {
        }

        @Override
        public void readTableData(OutputStream os, int startShard, int endShard) throws Exception {
            os.close();
        }

        @Override
        public void writeTableData(InputStream is, int startShard, int endShard) throws Exception {
            is.close();
        }

        @Override
        public String getPrivileges() {
            return "";
        }

        @Override
        public void setPrivileges(String privInfo) {
        }

        @Override
        public Map<Integer, Integer> getBatches(int numBatch, int dstShardCount, boolean disableShardCopy) {
            return batches;
        }
    }

    private abstract static class StubDB extends AbstractDB {
        @Override
        public boolean checkTableExistence(String tableName) {
            return false;
        }

        @Override
        public void prepareRead() {
        }

        @Override
        public void prepareWrite() {
        }

        @Override
        public Map<String, String> getGUC() {
            return null;
        }

        @Override
        public void setGUC(Map<String, String> gucMapping) {
        }

        @Override
        public String getExtension() {
            return null;
        }

        @Override
        public void setExtension(String extInfo) {
        }

        @Override
        public void createSchemas(List<String> schemaList) {
        }

        @Override
        public TablesMeta getMetadata(JSONObject shipList, JSONObject blackList, boolean restoreOwner, boolean restorePriv, boolean restoreForeign, boolean restoreView) {
            return null;
        }

        @Override
        public void recordMetadata(TablesMeta dbInfo) {
        }

        @Override
        public void restoreSPM(Map<String, List<String>> spmInfo) {
        }

        @Override
        public void restoreSLPM(Map<String, List<String>> slpmInfo) {
        }
    }
}
