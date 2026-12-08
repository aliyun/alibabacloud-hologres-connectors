package com.alibaba.hologres.shipper.generic;

import java.io.Closeable;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Map;

public abstract class AbstractTable implements Closeable {
    public abstract String getTableDDL();
    //return table DDL as a  string
    public abstract void setTableDDL(String DDLInfo) throws Exception;
    //set table DDL according to DDLInfo and user requirements
    public abstract void readTableData(OutputStream os, int startShard, int endShard) throws Exception;
    public abstract void writeTableData(InputStream is, int startShard, int endShard) throws Exception;
    public abstract String getPrivileges();
    public abstract void setPrivileges(String privInfo);
    public abstract Map<Integer, Integer> getBatches(int numBatch, int dstShardCount, boolean disableShardCopy);
    public void close() {}
    public int getShardCount() {return 0;}
}
