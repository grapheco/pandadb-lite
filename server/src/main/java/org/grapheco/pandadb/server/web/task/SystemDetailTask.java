package org.grapheco.pandadb.server.web.task;

import cn.hutool.system.oshi.CpuInfo;
import cn.hutool.system.oshi.OshiUtil;
import org.apache.log4j.Logger;
import org.grapheco.pandadb.server.web.enums.SystemStatusTypeEnum;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.db.KeyUtil;
import org.grapheco.pandadb.server.web.core.task.BaseTask;
import org.grapheco.pandadb.server.web.core.task.TaskService;
import org.grapheco.pandadb.server.web.model.common.DiskVO;
import org.grapheco.pandadb.server.web.enums.SystemStatusTypeEnum;

import java.io.File;
import java.net.InetAddress;
import java.text.DecimalFormat;
import java.time.Instant;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import static org.grapheco.pandadb.server.web.constant.CatalogConstant.*;
import static org.grapheco.pandadb.server.web.enums.SystemStatusTypeEnum.ONLINE;

/**
 * @author tmf
 * @description:
 * @date 2024-10-16
 */
@BaseTask("systemDetailTask")
public class SystemDetailTask implements TaskService {
    private static final long DELAY = 2;

    private static final TimeUnit UNIT = TimeUnit.MINUTES;
    private static oshi.SystemInfo sysInfo = new oshi.SystemInfo();
//    private static long mem = sysInfo.getHardware().getMemory().getTotal();

    @Override
    public ScheduledFuture<?> start(DBService db) {

        ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(5);

        return scheduler.scheduleWithFixedDelay(() -> {
            try {
                logger.debug("获取系统信息情况...");

                // 获取当前系统IP
                String ipAddress = InetAddress.getLocalHost().getHostAddress();

                // 获取当前系统IP对应的 ip_uuid,当作存储其他数据的key
                String key = "";
                Object existKey = db.get(SYSTEM_NODE_CATALOG, ipAddress);
                if (existKey == null) {
                    key = ipAddress + "_" + KeyUtil.createKey();
                    db.save(SYSTEM_NODE_CATALOG, ipAddress, key);
                }else {
                    key = existKey.toString();
                }

                // 系统状态
                db.save(SYSTEM_STATUS_CATALOG, key, SystemStatusTypeEnum.ONLINE.getValue());

                //运行时间, 定时任务的循环频率累加
                Long oldTime = db.get(SYSTEM_RUNTIME_CATALOG, key, Long.class);
                if(oldTime == null){
                    db.save(SYSTEM_RUNTIME_CATALOG, key, 0L);
                }else {
                    db.save(SYSTEM_RUNTIME_CATALOG, key, oldTime + UNIT.toMillis(DELAY));
                }

                // 磁盘占用
                handleDisk(db, key);

                // CPU占用
                handleCPU(db, key);

                // 内存占用
                handleMemory(db, key);

            }catch (Exception e) {
                e.printStackTrace();
            }

        }, 0 , DELAY , UNIT);
    }

    private void handleCPU(DBService db, String key) {
        try {
            String usedPercent = String.format("%.2f", sysInfo.getHardware().getProcessor().getSystemCpuLoad(100) * 100);

            //存储
            db.saveWithTimeSerial(SYSTEM_CPU_CATALOG, key, usedPercent, Instant.now());
        }catch (Exception e) {
            e.printStackTrace();
        }
    }

    private void handleMemory(DBService db, String key) {
        try {
            // 计算
            // 原始数据单位是byte, 1KB = 1024byte 1MB = 1024KB
            String usedPercent = "0";// String.format("%.2f", sysInfo.getHardware().getMemory().getAvailable() / 100.0);

            //存储
            db.saveWithTimeSerial(SYSTEM_MEMORY_CATALOG, key, usedPercent, Instant.now());

        }catch (Exception e){
            e.printStackTrace();
        }
    }

    private void handleDisk(DBService db, String key) {
        try {
            double total = 0;
            double available = 0;

            File[] files = File.listRoots();
            if(files == null || files.length == 0) return;

            for (File file : files) {
                total += file.getTotalSpace() * 1.0 / 1024 / 1024 / 1024;
                available += file.getFreeSpace() * 1.0 / 1024 / 1024 / 1024;
            }

            DiskVO value = new DiskVO(new DecimalFormat("#.#").format(total), new DecimalFormat("#.#").format(total -available));

            // 存储
            db.save(SYSTEM_DISK_CATALOG, key, value);
        }catch (Exception e) {
            e.printStackTrace();
        }

    }
    private Logger logger = Logger.getLogger(this.getClass());
}
