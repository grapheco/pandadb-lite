package biopanda.compressA.sccg;

import org.grapheco.biopanda.compressA.sccg.SCCG;
import org.junit.Test;

import java.io.IOException;

/**
 * @author cai584770
 * @date 2024/1/29 11:14
 * @Version
 */
public class TestSccg {
    String targetFilePath = "D:/GithubRepository/pandadb-lite/storage/src/test/biopanda/compressA/inputdata/pseudo410_chr1.fa";
    String referenceFilePath = "D:/GithubRepository/pandadb-lite/storage/src/test/biopanda/compressA/inputdata/pseudo424_chr1.fa";
    SCCG sccg = new SCCG();
    String zipFilePath = "D:/GithubRepository/pandadb-lite/storage/src/test/biopanda/compressA/inputdata/temp/pseudo410_chr1.fa.7z";
    String resultDirectory = "D:/GithubRepository/pandadb-lite/storage/src/test/biopanda/compressA/inputdata/result";


    @Test
    public void test01() throws IOException, InterruptedException {
        sccg.compress(targetFilePath,referenceFilePath);

    }

    @Test
    public void test02() throws IOException, InterruptedException {
        sccg.decompress(referenceFilePath,zipFilePath,resultDirectory);
    }

}
