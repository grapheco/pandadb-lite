import org.grapheco.cypherplusbio.sccg.SCCG;
import org.junit.jupiter.api.Test;

import java.io.IOException;

/**
 * @author cai584770
 * @date 2023/12/26 9:32
 * @Version
 */
public class TestSCCG {

    @Test // windows
    public void test01() throws IOException, InterruptedException {
        SCCG sccg = new SCCG();
        String refPath = "D:/GithubRepository/pandadb-lite/storage/src/test/biosequenceInput/pseudo410_chr1.fa";
        String tarPath = "D:/GithubRepository/pandadb-lite/storage/src/test/biosequenceInput/pseudo424_chr1.fa";
        sccg.compress(tarPath,refPath);

    }

    @Test // linux
    public void test02() throws IOException, InterruptedException{
        String referencePath = "src/test/biosequenceInput/pseudo410_chr1.fa";
        String targetPath = "src/test/biosequenceInput/pseudo424_chr1.fa";
        SCCG sccg = new SCCG();
        String result = sccg.compress(referencePath,targetPath);
        System.out.println(result);
    }



}
