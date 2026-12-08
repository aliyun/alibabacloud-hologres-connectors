package com.alibaba.hologres.shipper.localstorage;

import com.alibaba.hologres.shipper.generic.AbstractTable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Arrays;
import java.net.URLEncoder;
import java.util.HashMap;
import java.util.Map;

import static java.lang.Math.max;

public class LocalStorageTable extends AbstractTable {
    public static final Logger LOGGER = LoggerFactory.getLogger(LocalStorageTable.class);
    public static final int IO_BUFFER_SIZE = 1024 * 1024;
    public static final int COPY_BUFFER_SIZE = 256 * 1024;

    String tablePath;
    String tableName;
    String schemaName;
    String pureTableName;
    String encodedTableName;


    public LocalStorageTable(String DBPath, String tableName) {
        this.tableName = tableName;
        this.schemaName = tableName.split("\\.",2)[0];
        this.pureTableName = tableName.split("\\.",2)[1];
        try {
            this.encodedTableName = URLEncoder.encode(this.pureTableName, "UTF-8");
        }catch(UnsupportedEncodingException e) {
            LOGGER.error("Unsupported encoding", e);
        }
        this.tablePath = DBPath + '/' + schemaName + '/' + encodedTableName;
    }

    public String getTableDDL() {
        String DDLFilePath = tablePath+'/'+encodedTableName+".sql";
        String DDLInfo = null;
        try
        {
            DDLInfo = new String (Files.readAllBytes(Paths.get(DDLFilePath)));
        }
        catch (IOException e)
        {
            LOGGER.error("Failed reading DDL info for table "+tableName, e);
        }
        return DDLInfo;
    }

    public void setTableDDL(String DDLInfo) throws Exception{
        String DDLFilePath = tablePath+'/'+encodedTableName+".sql";
        try {
            File file = new File(DDLFilePath);
            file.getParentFile().mkdirs();
            try(FileWriter fw = new FileWriter(file)) {
                fw.write(DDLInfo);
            }
        }catch (IOException e) {
            LOGGER.error("Failed writing to "+DDLFilePath, e);
            throw e;
        }

    }


    public String getPrivileges() {
        String privFilePath = tablePath+'/'+encodedTableName+"_priv.sql";
        String privInfo = null;
        File privFile = new File(privFilePath);
        if(!privFile.exists()) {
            LOGGER.info("No privileges info stored for " + tableName);
            return privInfo;
        }
        try
        {
            privInfo = new String (Files.readAllBytes(Paths.get(privFilePath)));
        }
        catch (IOException e)
        {
            LOGGER.error("Failed reading privileges info from " + privFilePath, e);
        }
        return privInfo;
    }

    public void setPrivileges(String privInfo) {
        if(privInfo == null) {
            LOGGER.info("No privileges info for table " + tableName);
            return;
        }
        String privFilePath = tablePath+'/'+encodedTableName+"_priv.sql";
        try {
            File file = new File(privFilePath);
            file.getParentFile().mkdirs();
            try(FileWriter fw = new FileWriter(file)) {
                fw.write(privInfo);
            }
        }catch (IOException e) {
            LOGGER.error("Failed writing to " + privFilePath, e);
        }
    }

    public File getDataFile(int startShard, int endShard) {
        String dataFilePath = String.format("%s/%d-%d.data", tablePath, startShard, endShard);
        if (startShard == -1) {
            dataFilePath = String.format("%s/all.data", tablePath);
        }
        return new File(dataFilePath);
    }

    public void readTableData(OutputStream os, int startShard, int endShard) throws Exception {
        String dataFileSuffix = String.format("%d-%d.data", startShard, endShard);
        if (startShard == -1) {
            dataFileSuffix = ".data";
        }
        File table = new File(tablePath);
        File[] files = table.listFiles();
        Throwable primary = null;
        try {
            if (files != null) {
                byte[] buffer = new byte[IO_BUFFER_SIZE];
                for (File f : files) {
                    String fileName = f.getName();
                    if (fileName.endsWith(dataFileSuffix)) {
                        try (FileInputStream fs = new FileInputStream(f)) {
                            int bytesRead;
                            while ((bytesRead = fs.read(buffer)) != -1) {
                                os.write(buffer, 0, bytesRead);
                            }
                        }
                    }
                }
            }
            os.flush();
            LOGGER.info(String.format("Read table %s done", tableName));
        } catch (Throwable t) {
            primary = t;
            LOGGER.error("Failed reading data from table " + tableName, t);
            if (t instanceof Exception) {
                throw (Exception) t;
            }
            throw (Error) t;
        } finally {
            try {
                os.close();
            } catch (IOException e) {
                LOGGER.error("Failed closing OutputStream", e);
                if (primary != null) {
                    primary.addSuppressed(e);
                } else {
                    throw e;
                }
            }
        }
    }

    public void writeTableData(InputStream is, int startShard, int endShard) throws Exception {
        File file = getDataFile(startShard, endShard);
        File parent = file.getParentFile();
        if (parent != null) {
            parent.mkdirs();
        }
        boolean success = false;
        Throwable primary = null;
        try {
            try (OutputStream fs = new BufferedOutputStream(new FileOutputStream(file), IO_BUFFER_SIZE)) {
                byte[] buffer = new byte[COPY_BUFFER_SIZE];
                int bytesRead;
                while ((bytesRead = is.read(buffer)) != -1) {
                    fs.write(buffer, 0, bytesRead);
                }
                fs.flush();
            }
            success = true;
            LOGGER.info(String.format("Write table %s from shard %d to %d done", tableName, startShard, endShard));
        } catch (Throwable t) {
            primary = t;
            LOGGER.error("Failed writing data to table " + tableName, t);
            if (t instanceof Exception) {
                throw (Exception) t;
            }
            throw (Error) t;
        } finally {
            if (!success && file.exists() && !file.delete()) {
                LOGGER.warn("Failed deleting incomplete data file {}", file.getAbsolutePath());
            }
            try {
                is.close();
            } catch (IOException e) {
                LOGGER.error("Failed closing InputStream", e);
                if (primary != null) {
                    primary.addSuppressed(e);
                } else {
                    throw e;
                }
            }
        }
    }

    public Map<Integer, Integer> getBatches(int numBatch, int dstShardCount, boolean disableShardCopy) {
        Map<Integer, Integer> batches = new HashMap<>();
        Map<Integer, Integer> defaultBatches = new HashMap<>();
        defaultBatches.put(-1, -1);
        int shardCount = 0;
        File table = new File(tablePath);
        File[] files = table.listFiles();
        for (File f : files){
            String fileName = f.getName();
            if(fileName.endsWith(".data")) {
                String shardRange = fileName.split("\\.")[0];
                if(shardRange.equals("all")) {
                    return defaultBatches;
                }
                int startShard = Integer.parseInt(shardRange.split("-")[0]);
                int endShard = Integer.parseInt(shardRange.split("-")[1]);
                shardCount = max(shardCount, endShard);
                batches.put(startShard, endShard);
            }
        }
        if(shardCount == dstShardCount || dstShardCount == 0 || !disableShardCopy)
            return batches;
        return defaultBatches;
    }
}
