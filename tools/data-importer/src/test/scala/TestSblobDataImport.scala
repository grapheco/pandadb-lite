import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.blob.{BlobId, BlobIdGenerator, SBlobPointer}
import org.grapheco.pandadb.importer.PandaImporter
import org.junit.{Before, Test}

/**
 * @Author renhao
 * @Description:
 * @Data 2023/6/9 16:30
 * @Modified By:
 */
class TestSblobDataImport{

  /*
  * --nodes=/data/renhao/bio/bio/import/nodes_t/node_result1.csv
  --nodes=/data/renhao/bio/bio/import/nodes_t/node_result2.csv
  --nodes=/data/renhao/bio/bio/import/nodes_t/node_result3.csv
  --nodes=/data/renhao/bio/bio/import/nodes_t/node_result4.csv
  --nodes=/data/renhao/bio/bio/import/nodes_t/node_result_nuc1.csv
  --nodes=/data/renhao/bio/bio/import/nodes_t/node_result_nuc2.csv
  --nodes=/data/renhao/bio/bio/import/nodes_t/node_result_nuc3.csv
  --nodes=/data/renhao/bio/bio/import/nodes_t/node_result_nuc4.csv
  --nodes=/data/renhao/bio/bio/import/nodes_t/node_result_nuc5.csv
  --nodes=Nucleotide=/data/renhao/bio/bio/import/nodes_t/node_nuc_seq.csv
  --nodes=/data/renhao/bio/bio/import/nodes_t/bioproject.csv
  --nodes=/data/renhao/bio/bio/import/nodes_t/biosample.csv
  --nodes=/data/renhao/bio/bio/import/nodes_t/nuc.csv
  --nodes=Nucleotide=/data/renhao/bio/bio/import/nodes_t/nuc_seq.csv
  --nodes=/data/renhao/bio/bio/import/nodes_t/pubmed.csv
  --nodes=/data/renhao/bio/bio/import/nodes_t/taxonomy.csv
  *
  *--relationships=/data/renhao/bio/bio/import/relations_t/nuc.csv
  * */


//  --nodes=Taxonomy=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/static/tag_0_0.csv
  // --nodes=PubMed=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/comment_0_0.csv
  //--relationships=produce=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/comment_hasTag_tag_0_0.csv

  @Test
  def testImport(): Unit = {
    val cmd =
      """
        |panda-admin-import
        |--db-path=/data/renhao/bio/bio_100.db
        |--nodes=Taxonomy=/data/renhao/bio/bio/import/ldbc_data/tag_0_0.csv
        |--nodes=PubMed=/data/renhao/bio/bio/import/ldbc_data/comment_0_0.csv
        |--relationships=produce=/data/renhao/bio/bio/import/ldbc_data/comment_hasTag_tag_0_0.csv
        |--delimeter=| --array-delimeter=;
        |""".stripMargin

//    val cmd =
//      """
//        |panda-admin-import
//        |--db-path=/data/renhao/bio/bio_100.db
//        |--nodes=Place=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/nodes_t/place_0_0.csv
//        |--nodes=Organisation=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/nodes_t/organisation_0_0.csv
//        |--nodes=TagClass=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/nodes_t/tagclass_0_0.csv
//        |--nodes=Tag=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/nodes_t/tag_0_0.csv
//        |--nodes=Comment:Message=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/nodes_t/comment_0_0.csv
//        |--nodes=Forum=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/nodes_t/forum_0_0.csv
//        |--nodes=Person=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/nodes_t/person_0_0.csv
//        |--nodes=Post:Message=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/nodes_t/post_0_0.csv
//        |--relationships=IS_PART_OF=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/nodes_t/place_isPartOf_place_0_0.csv
//        |--relationships=IS_SUBCLASS_OF=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/nodes_t/tagclass_isSubclassOf_tagclass_0_0.csv
//        |--relationships=IS_LOCATED_IN=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/nodes_t/organisation_isLocatedIn_place_0_0.csv
//        |--relationships=HAS_TYPE=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/nodes_t/tag_hasType_tagclass_0_0.csv
//        |--relationships=HAS_CREATOR=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/nodes_t/comment_hasCreator_person_0_0.csv
//        |--relationships=IS_LOCATED_IN=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/nodes_t/comment_isLocatedIn_place_0_0.csv
//        |--relationships=REPLY_OF=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/nodes_t/comment_replyOf_comment_0_0.csv
//        |--relationships=REPLY_OF=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/nodes_t/comment_replyOf_post_0_0.csv
//        |--relationships=CONTAINER_OF=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/nodes_t/forum_containerOf_post_0_0.csv
//        |--relationships=HAS_MEMBER=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/nodes_t/forum_hasMember_person_0_0.csv
//        |--relationships=HAS_MODERATOR=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/nodes_t/forum_hasModerator_person_0_0.csv
//        |--relationships=HAS_TAG=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/nodes_t/forum_hasTag_tag_0_0.csv
//        |--relationships=HAS_INTEREST=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/nodes_t/person_hasInterest_tag_0_0.csv
//        |--relationships=IS_LOCATED_IN=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/nodes_t/person_isLocatedIn_place_0_0.csv
//        |--relationships=KNOWS=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/nodes_t/person_knows_person_0_0.csv
//        |--relationships=LIKES=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/nodes_t/person_likes_comment_0_0.csv
//        |--relationships=LIKES=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/nodes_t/person_likes_post_0_0.csv
//        |--relationships=HAS_CREATOR=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/nodes_t/post_hasCreator_person_0_0.csv
//        |--relationships=HAS_TAG=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/nodes_t/comment_hasTag_tag_0_0.csv
//        |--relationships=HAS_TAG=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/nodes_t/post_hasTag_tag_0_0.csv
//        |--relationships=IS_LOCATED_IN=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/nodes_t/post_isLocatedIn_place_0_0.csv
//        |--relationships=STUDY_AT=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/nodes_t/person_studyAt_organisation_0_0.csv
//        |--relationships=WORK_AT=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/nodes_t/person_workAt_organisation_0_0.csv
//        |--nodes=Place=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/static/place_0_0.csv
//        |--nodes=Organisation=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/static/organisation_0_0.csv
//        |--nodes=TagClass=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/static/tagclass_0_0.csv
//        |--nodes=Tag=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/static/tag_0_0.csv
//        |--nodes=Comment:Message=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/comment_0_0.csv
//        |--nodes=Forum=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/forum_0_0.csv
//        |--nodes=Person=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/person_0_0.csv
//        |--nodes=Post:Message=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/post_0_0.csv
//        |--relationships=IS_PART_OF=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/static/place_isPartOf_place_0_0.csv
//        |--relationships=IS_SUBCLASS_OF=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/static/tagclass_isSubclassOf_tagclass_0_0.csv
//        |--relationships=IS_LOCATED_IN=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/static/organisation_isLocatedIn_place_0_0.csv
//        |--relationships=HAS_TYPE=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/static/tag_hasType_tagclass_0_0.csv
//        |--relationships=HAS_CREATOR=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/comment_hasCreator_person_0_0.csv
//        |--relationships=IS_LOCATED_IN=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/comment_isLocatedIn_place_0_0.csv
//        |--relationships=REPLY_OF=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/comment_replyOf_comment_0_0.csv
//        |--relationships=REPLY_OF=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/comment_replyOf_post_0_0.csv
//        |--relationships=CONTAINER_OF=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/forum_containerOf_post_0_0.csv
//        |--relationships=HAS_MEMBER=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/forum_hasMember_person_0_0.csv
//        |--relationships=HAS_MODERATOR=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/forum_hasModerator_person_0_0.csv
//        |--relationships=HAS_TAG=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/forum_hasTag_tag_0_0.csv
//        |--relationships=HAS_INTEREST=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/person_hasInterest_tag_0_0.csv
//        |--relationships=IS_LOCATED_IN=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/person_isLocatedIn_place_0_0.csv
//        |--relationships=KNOWS=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/person_knows_person_0_0.csv
//        |--relationships=LIKES=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/person_likes_comment_0_0.csv
//        |--relationships=LIKES=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/person_likes_post_0_0.csv
//        |--relationships=HAS_CREATOR=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/post_hasCreator_person_0_0.csv
//        |--relationships=HAS_TAG=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/comment_hasTag_tag_0_0.csv
//        |--relationships=HAS_TAG=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/post_hasTag_tag_0_0.csv
//        |--relationships=IS_LOCATED_IN=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/post_isLocatedIn_place_0_0.csv
//        |--relationships=STUDY_AT=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/person_studyAt_organisation_0_0.csv
//        |--relationships=WORK_AT=/home/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/person_workAt_organisation_0_0.csv
//        |--delimeter=| --array-delimeter=;
//        |""".stripMargin

    val import_cmd_args = cmd.split("\\s+")
    PandaImporter.main(import_cmd_args)
  }
}
