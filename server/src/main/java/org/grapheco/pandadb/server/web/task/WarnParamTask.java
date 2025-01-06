package org.grapheco.pandadb.server.web.task;

import org.apache.log4j.Logger;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.task.BaseTask;
import org.grapheco.pandadb.server.web.core.task.TaskService;
import org.grapheco.pandadb.server.web.core.task.TaskUtil;
import org.grapheco.pandadb.server.web.enums.TaskStatusTypeEnum;
import org.grapheco.pandadb.server.web.enums.WarnOptionEnum;
import org.grapheco.pandadb.server.web.model.common.DiskVO;
import org.grapheco.pandadb.server.web.model.warnlog.WarnLog;
import org.grapheco.pandadb.server.web.model.warnparam.WarnParam;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.BaseKeyDTO;
import org.grapheco.pandadb.server.web.core.task.BaseTask;
import org.grapheco.pandadb.server.web.core.task.TaskService;
import org.grapheco.pandadb.server.web.core.task.TaskUtil;
import org.grapheco.pandadb.server.web.enums.TaskStatusTypeEnum;
import org.grapheco.pandadb.server.web.model.common.DiskVO;
import org.grapheco.pandadb.server.web.model.warnlog.WarnLog;
import org.grapheco.pandadb.server.web.model.warnparam.WarnParam;
import org.grapheco.pandadb.server.web.service.WarnSendMessage;
import org.grapheco.pandadb.server.web.service.WarnSendMessageFactory;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.task.BaseTask;
import org.grapheco.pandadb.server.web.core.task.TaskService;
import org.grapheco.pandadb.server.web.core.task.TaskUtil;
import org.grapheco.pandadb.server.web.enums.TaskStatusTypeEnum;
import org.grapheco.pandadb.server.web.enums.WarnOptionEnum;
import org.grapheco.pandadb.server.web.model.common.DiskVO;
import org.grapheco.pandadb.server.web.model.warnlog.WarnLog;
import org.grapheco.pandadb.server.web.model.warnparam.WarnParam;
import scala.Tuple2;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.grapheco.pandadb.server.web.constant.CatalogConstant.*;
import static org.grapheco.pandadb.server.web.enums.WarnOptionEnum.*;

/**
 * @author tmf
 * @description:
 * @date 2024-09-25
 */
@BaseTask("warnParamTask")
public class WarnParamTask implements TaskService {
    private Logger logger = Logger.getLogger(this.getClass());

    @Override
    public ScheduledFuture<?> start(DBService dbService) {
        // 定时扫描开启的阈值配置，并进行对应的处理
        ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1);

        return scheduler.scheduleAtFixedRate(() -> {
            try {
                // 获取开启的阈值列表
                Map<String, WarnParam> dataMap = dbService.gets(WARN_PARAM_CATALOG, WarnParam.class);
                List<WarnParam> openDataList = dataMap.values()
                        .stream()
                        .filter(item -> TaskStatusTypeEnum.ON.getValue().equals(item.getStatus()))
                        .collect(Collectors.toList());

                logger.debug("定时任务-开启阈值监测 启动阈值配置数量:" + openDataList.size());

                // 删除已经去掉的配置的定时任务
                Set<String> openKeys = openDataList.stream()
                        .map(BaseKeyDTO::getKey)
                        .map(item -> WARN_PARAM_CATALOG + "_" + item)
                        .collect(Collectors.toSet());
                List<String> undeleteTaskKeys = TaskUtil.TASKS_MAP.keySet().stream()
                        .filter(item -> item.startsWith(WARN_PARAM_CATALOG))
                        .filter(item -> !openKeys.contains(item))
                        .collect(Collectors.toList());
                undeleteTaskKeys.forEach(item -> TaskUtil.TASKS_MAP.remove(item));

                // 处理开启的配置
                for (WarnParam warnParam : openDataList) {
                    String warnParamKey = warnParam.getKey();
                    String taskKey = WARN_PARAM_CATALOG + "_" + warnParamKey;

                    // 已经开启的任务跳过
                    if(TaskUtil.getTask(taskKey) != null) continue;

                    // 添加处理对应配置项的定时任务
                    Optional.ofNullable(getTaskByWarnOption(warnParam, dbService))
                            .ifPresent(task -> TaskUtil.addTask(taskKey, task));
                }
            }catch (Exception e) {
                e.printStackTrace();
            }

        }, 0, 10, TimeUnit.SECONDS);

    }

    private ScheduledFuture<?> getTaskByWarnOption(WarnParam warnParam, DBService dbService) {
        ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1);
        String warnOption = warnParam.getWarnOption();

        if (WarnOptionEnum.SYSTEM_MEMORY.getValue().equals(warnOption)) {
            return scheduler.scheduleAtFixedRate(() -> handleSystemMemory(warnParam, dbService),
                    0,
                warnParam.getRate(),
                TimeUnit.MILLISECONDS
            );
        }

        if (WarnOptionEnum.SYSTEM_CPU.getValue().equals(warnOption)) {
            return scheduler.scheduleAtFixedRate(() ->
                handleSystemCpu(warnParam, dbService),
                    0,
                warnParam.getRate(),
                TimeUnit.MILLISECONDS
            );
        }

        if (WarnOptionEnum.SYSTEM_DISK.getValue().equals(warnOption)) {
            return scheduler.scheduleAtFixedRate(
                () -> handleSystemDisk(warnParam, dbService),
                0,
                warnParam.getRate(),
                TimeUnit.MILLISECONDS
            );
        }

        if(WarnOptionEnum.DATABASE_READ.getValue().equals(warnOption)) {
            return scheduler.scheduleAtFixedRate(() ->
                handleDatabaseRead(warnParam, dbService),
              0,
                warnParam.getRate(),
                TimeUnit.MILLISECONDS
            );
        }

        if(WarnOptionEnum.DATABASE_WRITE.getValue().equals(warnOption)) {
            return scheduler.scheduleAtFixedRate(() ->
                    handleDatabaseWrite(warnParam, dbService),
                    0,
                    warnParam.getRate(),
                    TimeUnit.MILLISECONDS
            );
        }
        return null;
    }

    private void handleDatabaseRead(WarnParam warnParam, DBService dbService) {
        try {
            // 计算阈值
            double threshold = Double.parseDouble(warnParam.getThreshold());

            Instant now = Instant.now();
            Map<String, Tuple2<Instant, Object>[]> readNodeMap = dbService.getsWithTimeSerial(DATABASE_READ_CATALOG, now.minus(Duration.ofMinutes(10)), now);
            if(readNodeMap.isEmpty()) return;

            for (String key : readNodeMap.keySet()) {
                if(readNodeMap.get(key) == null || readNodeMap.get(key)[0] == null) continue;

                // 获取当前值
                double currentValue = Double.parseDouble(readNodeMap.get(key)[0]._2().toString());

                if(currentValue > threshold) {
                    handleWarn(warnParam, dbService, key);
                }
            }
        }catch (Exception e) {
            e.printStackTrace();
        }

    }

    private void handleDatabaseWrite(WarnParam warnParam, DBService dbService) {
        try {
            // 计算阈值
            double threshold = Double.parseDouble(warnParam.getThreshold());

            Instant now = Instant.now();
            Map<String, Tuple2<Instant, Object>[]> writeNode = dbService.getsWithTimeSerial(DATABASE_WRITE_CATALOG, now.minus(Duration.ofMinutes(10)), now);
            if(writeNode.isEmpty()) return;

            for (String key : writeNode.keySet()) {
                if(writeNode.get(key) == null || writeNode.get(key)[0] == null) continue;

                // 获取当前值
                double currentValue = Double.parseDouble(writeNode.get(key)[0]._2().toString());

                if(currentValue > threshold) {
                    handleWarn(warnParam, dbService, key);
                }

            }
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private void handleSystemCpu( WarnParam warnParam, DBService dbService){
        try {
            // 计算阈值
            double threshold = Double.parseDouble(warnParam.getThreshold());

            Instant now = Instant.now();
            Map<String, Tuple2<Instant, Object>[]> cpuMap = dbService.getsWithTimeSerial(SYSTEM_CPU_CATALOG, now.minus(Duration.ofMinutes(10)), now);
            if(cpuMap.isEmpty()) return;

            for (String key : cpuMap.keySet()) {
                if(cpuMap.get(key) == null || cpuMap.get(key)[0] == null) continue;

                // 获取当前值
                double currentValue = Double.parseDouble(cpuMap.get(key)[0]._2().toString());

                if(currentValue > threshold) {
                    handleWarn(warnParam, dbService, key);
                }

            }
        } catch (Exception e) {
            e.printStackTrace();
        }

    }

    private void handleSystemMemory( WarnParam warnParam, DBService dbService){
        try {
            // 计算阈值
            double threshold = Double.parseDouble(warnParam.getThreshold());

            Instant now = Instant.now();
            Map<String, Tuple2<Instant, Object>[]> memoryMap = dbService.getsWithTimeSerial(SYSTEM_MEMORY_CATALOG, now.minus(Duration.ofMinutes(10)), now);
            if(memoryMap.isEmpty()) return;

            for (String key : memoryMap.keySet()) {
                if(memoryMap.get(key) == null || memoryMap.get(key)[0] == null) continue;

                // 获取当前值
                double currentValue = Double.parseDouble(memoryMap.get(key)[0]._2().toString());

                if(currentValue > threshold) {
                    handleWarn(warnParam, dbService, key);
                }

            }
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private void handleSystemDisk( WarnParam warnParam, DBService dbService){
        try {
            // 计算阈值
            double threshold = Double.parseDouble(warnParam.getThreshold());

            // 获取数据
            Map<String, DiskVO> diskMap = dbService.gets(SYSTEM_DISK_CATALOG, DiskVO.class);
            if(diskMap.isEmpty()) return;

            for (String key : diskMap.keySet()) {
                // 获取当前值
                DiskVO diskVO = diskMap.get(key);
                double currentValue = Double.parseDouble(diskVO.getUsed()) * 100 / Double.parseDouble(diskVO.getTotal());

                // 如果当前值超过阈值
                if( currentValue > threshold ){
                    handleWarn(warnParam, dbService, key);
                }
            }
        }catch (Exception e) {
            e.printStackTrace();
        }

    }

    private WarnLog createWarnLog(WarnParam warnParam, Instant warnTime, String ip){
        WarnLog item = new WarnLog();

        item.setKey(warnParam.getKey());
        item.setTime(String.valueOf(warnTime.toEpochMilli()));
        item.setLevel(warnParam.getWarnLevel());
        item.setIsSend(0);
        item.setSendPath(warnParam.getWarnPath());
        item.setRemark(warnParam.getRemark());
        item.setSendType(warnParam.getSendType());
        item.setContent("节点IP:" + ip + " 告警内容:" + warnParam.getContent());

        return item;
    }

    public static void sendMessage(String catalog, WarnLog warnLog, DBService dbService){
        WarnSendMessage service = WarnSendMessageFactory.getWarnSendMessage(warnLog.getSendType());

        Optional.ofNullable(service)
                .ifPresent(item -> {
                    boolean success = item.send(warnLog.getTime(), warnLog.getLevel(),warnLog.getContent(), warnLog.getSendPath());

                    // 成功发送修改告警记录
                    if(success){
                        warnLog.setIsSend(1);

                        dbService.saveWithTimeSerial(
                                catalog,
                                warnLog.getKey(),
                                warnLog,
                                Instant.ofEpochMilli(Long.parseLong(warnLog.getTime()))
                        );

                    }
                });
    }

    private void handleWarn(WarnParam warnParam, DBService dbService, String key){
        String catalog = WARN_LOG_CATALOG + warnParam.getWarnLevel();
        Instant warnTime = Instant.now();

        String systemNodeIp = Optional.ofNullable(key.split("_")[0])
                .orElse("解析IP失败");

        // 创建告警记录
        WarnLog warnLog = createWarnLog(warnParam, warnTime, systemNodeIp);

        // 保存告警记录, 告警阈值配置的key当作告警记录的key
        dbService.saveWithTimeSerial(catalog, warnParam.getKey(), warnLog, warnTime);

        // 发送消息
        sendMessage(catalog, warnLog, dbService);
    }

}
