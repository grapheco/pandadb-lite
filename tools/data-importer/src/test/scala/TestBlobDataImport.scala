import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.blob.{BlobId, BlobIdGenerator, SBlobPointer}
import org.grapheco.pandadb.importer.PandaImporter
import org.junit.{Before, Test}
/**
 * @Author: RenHao
 * @Description:
 * @Date: Created at 1/11/24 4:43 PM
 * @Modified By:
 */
class TestBlobDataImport {

  @Test
  def testImport(): Unit = {


        val cmd =
          """
            |panda-admin-import
            |--db-path=/data/renhao/bio/ldbc_1000_new.db
            |--nodes=Place=/data/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/static/place_0_0.csv
            |--nodes=Organisation=/data/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/static/organisation_0_0.csv
            |--nodes=TagClass=/data/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/static/tagclass_0_0.csv
            |--nodes=Tag=/data/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/static/tag_0_0.csv
            |--nodes=Comment:Message=/data/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/comment_0_0.csv
            |--nodes=Forum=/data/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/forum_0_0.csv
            |--nodes=Person=/data/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/person_0_0.csv
            |--nodes=Post:Message=/data/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/post_0_0.csv
            |--relationships=IS_PART_OF=/data/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/static/place_isPartOf_place_0_0.csv
            |--relationships=IS_SUBCLASS_OF=/data/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/static/tagclass_isSubclassOf_tagclass_0_0.csv
            |--relationships=IS_LOCATED_IN=/data/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/static/organisation_isLocatedIn_place_0_0.csv
            |--relationships=HAS_TYPE=/data/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/static/tag_hasType_tagclass_0_0.csv
            |--relationships=HAS_CREATOR=/data/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/comment_hasCreator_person_0_0.csv
            |--relationships=IS_LOCATED_IN=/data/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/comment_isLocatedIn_place_0_0.csv
            |--relationships=REPLY_OF=/data/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/comment_replyOf_comment_0_0.csv
            |--relationships=REPLY_OF=/data/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/comment_replyOf_post_0_0.csv
            |--relationships=CONTAINER_OF=/data/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/forum_containerOf_post_0_0.csv
            |--relationships=HAS_MEMBER=/data/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/forum_hasMember_person_0_0.csv
            |--relationships=HAS_MODERATOR=/data/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/forum_hasModerator_person_0_0.csv
            |--relationships=HAS_TAG=/data/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/forum_hasTag_tag_0_0.csv
            |--relationships=HAS_INTEREST=/data/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/person_hasInterest_tag_0_0.csv
            |--relationships=IS_LOCATED_IN=/data/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/person_isLocatedIn_place_0_0.csv
            |--relationships=KNOWS=/data/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/person_knows_person_0_0.csv
            |--relationships=LIKES=/data/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/person_likes_comment_0_0.csv
            |--relationships=LIKES=/data/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/person_likes_post_0_0.csv
            |--relationships=HAS_CREATOR=/data/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/post_hasCreator_person_0_0.csv
            |--relationships=HAS_TAG=/data/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/comment_hasTag_tag_0_0.csv
            |--relationships=HAS_TAG=/data/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/post_hasTag_tag_0_0.csv
            |--relationships=IS_LOCATED_IN=/data/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/post_isLocatedIn_place_0_0.csv
            |--relationships=STUDY_AT=/data/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/person_studyAt_organisation_0_0.csv
            |--relationships=WORK_AT=/data/renhao/LDBCSNB/ldbc_snb_interactive_v1_impls-main/cypher/test-data/converted/dynamic/person_workAt_organisation_0_0.csv
            |--delimeter=| --array-delimeter=;
            |""".stripMargin

    val import_cmd_args = cmd.split("\\s+")
    PandaImporter.main(import_cmd_args)
  }
}
