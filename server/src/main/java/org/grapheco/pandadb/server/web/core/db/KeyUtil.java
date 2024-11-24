package org.grapheco.pandadb.server.web.core.db;

import org.grapheco.pandadb.server.web.core.request.ServiceException;

import java.math.BigInteger;
import java.security.MessageDigest;
import java.util.Random;

/**
 * @author tmf
 * @description:
 * @date 2024-09-29
 */
public class KeyUtil {
    public static String createKey() {
        try {
            final long timestamp = System.currentTimeMillis();
            Random random = new Random();
            int randomSuffix = random.nextInt(1000);
            String id = timestamp + "-" + randomSuffix;

            MessageDigest md5 = MessageDigest.getInstance("MD5");
            md5.update(id.getBytes());
            byte[] digest = md5.digest();

            BigInteger bigInt = new BigInteger(1, digest);

            return bigInt.toString(16);
        }catch (Exception e) {
            throw new ServiceException("生成Key失败");
        }

    }
}
