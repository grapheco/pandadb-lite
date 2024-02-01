package org.grapheco.biopanda.compressA.sccg.tools;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;

/**
 * @author cai584770
 * @date 2024/1/29 11:38
 * @Version
 */
public class Time {

    public static long getCPUTime() {
        ThreadMXBean bean = ManagementFactory.getThreadMXBean();
        return bean.isCurrentThreadCpuTimeSupported() ? bean.getCurrentThreadCpuTime() : 0L;
    }




}
