package org.grapheco.pandadb.server.web.core.db;

import cn.hutool.core.io.FileUtil;
import cn.hutool.core.util.ObjectUtil;
import cn.hutool.json.JSONUtil;
import org.grapheco.pandadb.facade.GraphDatabaseService;
import org.grapheco.pandadb.facade.PandaTransaction;
import org.grapheco.pandadb.facade.SystemFacade;
import org.rocksdb.BackupInfo;
import scala.Option;
import scala.Tuple2;
import scala.Tuple3;
import scala.collection.Iterator;
import scala.collection.mutable.MutableList;

import java.io.File;
import java.time.Instant;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

import static org.grapheco.pandadb.server.web.constant.DataBackupConstant.DEFAULT_DATA_BACKUP_OVERALL_SITUATION;
import static org.grapheco.pandadb.server.web.constant.DataBackupConstant.DEFAULT_DATA_BACKUP_SAVE_PATH;

/**
 * @author tmf
 * @description:
 * @date 2024-09-25
 */
public class DBServiceImpl implements DBService {

    private GraphDatabaseService db;

    private Map<String, PandaTransaction> queryMap = new ConcurrentHashMap<>();

    private Map<String, Thread> queryThread = new ConcurrentHashMap<>();

    public static final String DEFAULT_CATALOG = "default_catalog";

    public static final String DEFAULT_TIME_SERIAL_CATALOG = "default_time_serial_catalog";

    public DBServiceImpl(GraphDatabaseService db, Map<String, PandaTransaction> queryMap, Map<String, Thread> queryThread) {
        this.db = db;
        this.queryMap = queryMap;
        this.queryThread = queryThread;
    }

    @Override
    public void save(String catalog, String key, Object value) {
        // 处理基本类型
        if(value instanceof String || ObjectUtil.isBasicType(value)) {
            SystemFacade.saveKeyValue(catalog, key, value);
            return;
        }

        // javaBean就转换成Json
        String valueJsonStr = JSONUtil.toJsonStr(value);
        SystemFacade.saveKeyValue(catalog, key, valueJsonStr);
    }

    @Override
    public void save(String key, Object value) {
        save(DEFAULT_CATALOG, key, value);
    }

    @Override
    public <T> T get(String catalog, String key, Class<T> clazz) {
        Option<Object> keyValue = SystemFacade.getKeyValue(catalog, key);
        if(keyValue.isEmpty()){
            return null;
        }

        Object value = keyValue.get();

        if (JSONUtil.isJson(value.toString())) {
            return JSONUtil.toBean(value.toString(), clazz);
        }

        return clazz.cast(value);
    }

    @Override
    public Object get(String catalog, String key) {
        Option<Object> keyValue = SystemFacade.getKeyValue(catalog,key);
        if(keyValue.isEmpty()){
            return null;
        }

        return keyValue.get();
    }

    @Override
    public <T> T get(String key, Class<T> valueType) {
        return get(DEFAULT_CATALOG, key, valueType);
    }

    @Override
    public Object get(String key) {
        return get(DEFAULT_CATALOG, key);
    }

    @Override
    public  <T> Map<String, T> gets(String catalog, Class<T> valueType){
        Tuple2<String, Object>[] data = SystemFacade.getKeyValues(catalog);

        if(data == null || data.length == 0) {
            return new HashMap<>();
        }

        return Arrays.stream(data).collect(Collectors.toMap(
                        Tuple2::_1,
                        item -> {
                            String value = item._2().toString();
                            if (JSONUtil.isJson(value)) {
                                return JSONUtil.toBean(value, valueType);
                            }
                            return valueType.cast(item._2());
                        }
                )
        );
    }

    @Override
    public  <T> Map<String, T> gets(Class<T> valueType){
        return gets(DEFAULT_CATALOG, valueType);
    }

    @Override
    public void delete(String catalog, String key) {
        SystemFacade.deleteKeyValue(catalog, key);
    }

    @Override
    public void delete(String catalog) {
        SystemFacade.deleteKeyValues(catalog);
    }

    @Override
    public void saveWithTimeSerial(String key, Object value, Instant createTimestamp) {
        saveWithTimeSerial(DEFAULT_TIME_SERIAL_CATALOG, key, value, createTimestamp);
    }

    @Override
    public void saveWithTimeSerial(String catalog, String key, Object value, Instant createTimestamp) {
        // 处理基本类型
        if(value instanceof String || ObjectUtil.isBasicType(value)) {
            SystemFacade.saveTimeSerialData(
                    catalog,
                    key,
                    new Tuple2[]{new Tuple2<>(createTimestamp, value)}
            );
            return;
        }

        // javaBean就转换成Json
        String valueJsonStr = JSONUtil.toJsonStr(value);
        SystemFacade.saveTimeSerialData(
                catalog,
                key,
                new Tuple2[]{new Tuple2<>(createTimestamp, valueJsonStr)}
        );
    }

    @Override
    public Tuple2<Instant, Object>[] getWithTimeSerial(String key, Instant beginTimestamp, Instant endTimestamp){
        return getWithTimeSerial(DEFAULT_TIME_SERIAL_CATALOG, key, beginTimestamp, endTimestamp);
    }

    @Override
    public Tuple2<Instant, Object>[] getWithTimeSerial(String catalog, String key, Instant beginTimestamp, Instant endTimestamp){
        Tuple2<Instant, Object>[] data = SystemFacade.getTimeSerialData(catalog, key, beginTimestamp, endTimestamp);

        if(data == null || data.length == 0) {
            return null;
        }

        return data;
    }


    @Override
    public Map<String, Tuple2<Instant, Object>[]> getsWithTimeSerial(String catalog, Instant beginTimestamp, Instant endTimestamp){
        Tuple2<String, Tuple2<Instant, Object>[]>[] data = SystemFacade.getTimeSerialKeyValues(catalog, beginTimestamp, endTimestamp);

        if(data == null || data.length == 0) {
            return new HashMap<>();
        }

        return Arrays.stream(data).collect(Collectors.toMap(Tuple2::_1, Tuple2::_2));
    }

    @Override
    public Map<String, Tuple2<Instant, Object>[]> getsWithTimeSerial(Instant beginTimestamp, Instant endTimestamp){
        return getsWithTimeSerial(DEFAULT_TIME_SERIAL_CATALOG, beginTimestamp, endTimestamp);
    }

    @Override
    public void deleteWithTimeSerial(String catalog, String key, Instant beginDate, Instant endDate) {
        SystemFacade.deleteTimeSerialData(catalog, key, beginDate, endDate);
    }

    @Override
    public void deleteWithTimeSerial(String catalog) {
        SystemFacade.deleteTimeSerialKeyValues(catalog);
    }

    @Override
    public boolean hasKey(String key) {
        return hasKey(DEFAULT_CATALOG, key);
    }

    @Override
    public boolean hasKey(String catalog, String key) {
        return !SystemFacade.getKeyValue(catalog, key).isEmpty();
    }

    @Override
    public boolean hasKeyWithTimeSerial(String key){
        return hasKeyWithTimeSerial(DEFAULT_TIME_SERIAL_CATALOG, key);
    }

    @Override
    public boolean hasKeyWithTimeSerial(String catalog, String key){
        Tuple2<Instant, Object>[] data = SystemFacade.getTimeSerialData(catalog, key, Instant.ofEpochMilli(0), Instant.MAX);

        return data == null || data.length == 0;
    }

    @Override
    public boolean validateUser(String userName, String password) {
        String channelId = java.util.UUID.randomUUID().toString();//todo move to client
        return SystemFacade.authenticateUser(userName, password, channelId);
    }

    @Override
    public TaskResult fullBackup(String key) {
        return fullBackup(DEFAULT_DATA_BACKUP_SAVE_PATH, key);
    }

    @Override
    public TaskResult fullBackup(String backupPath, String key) {
        TaskResult result = new TaskResult();
        try {
            // 在全局备份目录进行备份
            String overallPath = backupPath + DEFAULT_DATA_BACKUP_OVERALL_SITUATION;//todo buggy
            File overallFolder = new File(overallPath);
            if(overallFolder.exists()) {
                // 如果存在，由于全量备份，所有需要删除原有文件后进行备份
                FileUtil.del(overallPath);
            }
            overallFolder.mkdirs();

            // 备份到全局备份
            backupPandaDB(overallPath);

            // 创建此次备份文件夹并移动文件
            String savePath = backupPath + File.separator + key;
            File saveFolder = new File(savePath);
            if(saveFolder.exists()) {
                FileUtil.del(saveFolder);
            }
            saveFolder.mkdir();

            FileUtil.copyContent(overallFolder, saveFolder, true);

            result.setBackupPath(savePath);
            result.setSuccess(true);
            result.setVersion(getFirstVersion(key));
        }catch (Exception e) {
            result.setSuccess(false);
            result.setErrorMessage(e.getMessage());
        }
        return result;
    }

    @Override
    public TaskResult incrementalBackup(String key) {
        return incrementalBackup(DEFAULT_DATA_BACKUP_SAVE_PATH, key);
    }

    @Override
    public TaskResult incrementalBackup(String backupPath, String key) {
        TaskResult result = new TaskResult();

        try {
            // 在全局备份目录进行备份
            String overallPath = backupPath + DEFAULT_DATA_BACKUP_OVERALL_SITUATION;
            File overallFolder = new File(overallPath);//todo buggy
            if(!overallFolder.exists()) {
                overallFolder.mkdirs();
            }

            // 备份到全局备份
            backupPandaDB(overallPath);

            // 创建此次备份文件夹并移动文件
            String savePath = backupPath + File.separator + key;
            File saveFolder = new File(savePath);
            if(saveFolder.exists()) {
                FileUtil.del(saveFolder);
            }
            saveFolder.mkdir();

            FileUtil.copyContent(overallFolder, saveFolder, true);

            result.setBackupPath(savePath);
            result.setSuccess(true);
            result.setVersion(getFirstVersion(key));
        }catch (Exception e) {
            result.setSuccess(false);
            result.setErrorMessage(e.getMessage());
        }
        return result;
    }

    @Override
    public TaskResult restore(String version) {
      return restore(DEFAULT_DATA_BACKUP_SAVE_PATH, version);
    }

    @Override
    public TaskResult restore(String backupPath, String version) {
        TaskResult result = new TaskResult();
        result.setBackupPath(backupPath);
        result.setVersion(version);
        try {
            restorePandaDB(backupPath, version);
            result.setSuccess(true);
        }catch (Exception e) {
            e.printStackTrace();
            result.setSuccess(false);
            result.setErrorMessage(e.getMessage());
        }
        return result;
    }


    private String getFirstVersion(String key){
        String backupPath = DEFAULT_DATA_BACKUP_SAVE_PATH + File.separator + key;
        Iterator<Tuple2<String, scala.collection.Iterable<Tuple3<BackupInfo, String, String>>>> iterator = backupListPandaDB(backupPath).iterator();

        if(iterator.hasNext()){
            return iterator.next()._1();
        }

        throw new RuntimeException("获取版本号失败");
    }

    private void restorePandaDB(String backupPath, String version) {
        //TODO 调用数据恢复, 数据恢复接口调用有问题
        SystemFacade.restore("default", backupPath, version);
    }

    private void backupPandaDB(String backupPath) {
        // TODO 添加dbName参数
        SystemFacade.backup("default", backupPath, 10);
    }

    private scala.collection.immutable.Map<String, scala.collection.Iterable<Tuple3<BackupInfo, String, String>>> backupListPandaDB(String backupPath) {
        // TODO 添加dbName参数
        return SystemFacade.listBackups("default", backupPath);
    }
}
