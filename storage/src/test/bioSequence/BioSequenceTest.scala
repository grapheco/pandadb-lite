//
//import org.grapheco.cypherplus.BioSequence
//import org.grapheco.lynx.types.property.{LynxInteger, LynxString}
//import org.junit.{Assert, Test}
//
///**
// * @author cai584770
// * @date 2024/1/15 13:59
// * @Version
// */
//class BioSequenceTest extends TestBase{
//
//  @Test
//  def test(): Unit = {
//    val bioSequence0 = BioSequence.EMPTY
//    println(bioSequence0)
//
//    val bioSequence1 = BioSequence.fromFile("D:/GithubRepository/lynx-bioPanda/testinput/biosequenceInput/pseudo410_chr1.fa", "D:/GithubRepository/lynx-bioPanda/testinput/biosequenceInput/pseudo424_chr1.fa")
//    println(bioSequence1)
//
//
//    val by1 = bioSequence1.toBytes()
//    println(by1)
//
//    val bioSequence2 = BioSequence.fromBytes(by1)
//    println(bioSequence2)
//    println(bioSequence2.sequence)
//    println(bioSequence2.length)
//    println(bioSequence2.referenceInformation)
//    println(bioSequence2.information)
//  }
//
////    @Test
////    def test1(): Unit = {
////      val version1: String = "version1"
////      val result1 = runOnDemoGraph(s"return <https://www.baidu.com/img/flexible/logo/pc/result.png> -> testVersion@<${version1}> as result;")
////        .records().next().get("result")
////      Assert.assertEquals(s"The versionNumber is ${version1}", result1.get.asInstanceOf[LynxString].value)
////    }
//
//
//  @Test
//  def testFuncs(): Unit = {
////    Assert.assertEquals(0, runOnDemoGraph("return BioSequence.empty() as biosequence").records.next().apply("biosequence")
////      .asInstanceOf[LynxBioSequence].bioSequence.length)
////
////    Assert.assertEquals(0, runOnDemoGraph("return BioSequence.len(BioSequence.empty()) as len").records.next().apply("len").asInstanceOf[LynxInteger].v)
//
//    runOnDemoGraph("create (n: Plant {name:'Arabidopsis thaliana', chromosome: BioSequence.fromFile('D:/GithubRepository/pandadb-lite/storage/src/test/biosequenceInput/pseudo410_chr1.fa','D:/GithubRepository/pandadb-lite/storage/src/test/biosequenceInput/pseudo424_chr1.fa')})")
//
//    val len2 = runOnDemoGraph("return BioSequence.len(BioSequence.fromFile('D:/GithubRepository/pandadb-lite/storage/src/test/biosequenceInput/pseudo351_chr1.fa','D:/GithubRepository/pandadb-lite/storage/src/test/biosequenceInput/pseudo403_chr1.fa')) as len").records.next().apply("len").asInstanceOf[LynxInteger].v
//
//    val tarPath1 = "D:/GithubRepository/pandadb-lite/storage/src/test/biosequenceInput/pseudo410_chr1.fa"
//    val refPath1 = "D:/GithubRepository/pandadb-lite/storage/src/test/biosequenceInput/pseudo424_chr1.fa"
//    val bioSequence1 = BioSequence.fromFile(tarPath1, refPath1)
//
//    val tarPath2 = "D:/GithubRepository/pandadb-lite/storage/src/test/biosequenceInput/pseudo351_chr1.fa"
//    val refPath2 = "D:/GithubRepository/pandadb-lite/storage/src/test/biosequenceInput/pseudo403_chr1.fa"
//    val bioSequence2 = BioSequence.fromFile(tarPath2,refPath2)
//
//    Assert.assertEquals(len2, bioSequence2.length)
//
//
//    val result = runOnDemoGraph(
//      """
//        match (n) where n.name='Arabidopsis thaliana'
//        return BioSequence.len(n.chromosome) as len,
//        BioSequence.referenceInformation(n.chromosome) as referenceInformation,
//        BioSequence.targetInformation(n.chromosome) as infromation
//        """).records.next()
//
//    Assert.assertEquals(bioSequence1.length, result.apply("len").asInstanceOf[LynxInteger].v)
//    Assert.assertEquals(bioSequence1.referenceInformation.toString(), result.apply("referenceInformation").asInstanceOf[LynxString].v)
//    Assert.assertEquals(bioSequence1.information.toString(), result.apply("infromation").asInstanceOf[LynxString].v)
//
////    Assert.assertEquals(1, runOnDemoGraph("match (n) where BioSequence.referenceInformation(n.chromosome)='image/jpeg' return n").records().size);
////    Assert.assertEquals(1, runOnDemoGraph("match (n) where BioSequence.infromation(n.chromosome)='image' return n").records().size);
//
//
//  }
//
//
//
//}
