package org.grapheco.pandadb.server.web.core.db;


import scala.Tuple2;

import java.time.Instant;
import java.util.Map;

/**
 * @author tmf
 * @description:
 * @date 2024-09-25
 */
public interface DBService {
     // ============== 不带时间信息 ===============
     void save(String catalog, String key, Object value);

     void save(String key, Object value);

     <T> T get(String catalog, String key, Class<T> type);

     Object get(String catalog, String key);

     <T> T get(String key, Class<T> valueType);

     Object get(String key);

     <T> Map<String, T> gets(String catalog, Class<T> valueType);

     <T> Map<String, T> gets(Class<T> valueType);

     void delete(String catalog, String key);

     void delete(String catalog);

     boolean hasKey(String key);

     boolean hasKey(String catalog, String key);

     // ============== 带时间信息 ===============
     void saveWithTimeSerial(String key, Object value, Instant createTimestamp);

     void saveWithTimeSerial(String catalog, String key, Object value, Instant createTimestamp);

     Tuple2<Instant, Object>[] getWithTimeSerial(String key, Instant beginTimestamp, Instant endTimestamp);

     Tuple2<Instant, Object>[] getWithTimeSerial(String catalog, String key, Instant beginTimestamp, Instant endTimestamp);

     Map<String, Tuple2<Instant, Object>[]> getsWithTimeSerial(String catalog, Instant beginTimestamp, Instant endTimestamp);

     Map<String, Tuple2<Instant, Object>[]> getsWithTimeSerial(Instant beginTimestamp, Instant endTimestamp);

     void deleteWithTimeSerial(String catalog, String key, Instant beginDate, Instant endDate);

     void deleteWithTimeSerial(String catalog);

     boolean hasKeyWithTimeSerial(String key);

     boolean hasKeyWithTimeSerial(String catalog,String key);

     boolean validateUser(String userName, String password);

     // =============== 备份与恢复 =======================
     /**
      * 全量备份
      * @return
      */
     TaskResult fullBackup(String key);
     TaskResult fullBackup(String backupPath, String key);

     /**
      * 增量备份
      * @return
      */
     TaskResult incrementalBackup(String key);
     TaskResult incrementalBackup(String backupPath, String key);

     // 恢复
     TaskResult restore(String version);
     TaskResult restore(String backupPath,String version);
}
