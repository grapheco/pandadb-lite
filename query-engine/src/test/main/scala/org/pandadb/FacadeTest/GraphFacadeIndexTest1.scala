package org.pandadb.FacadeTest

import org.grapheco.pandadb.GraphDatabaseBuilder
import org.grapheco.pandadb.facade.IndexedNodeFilter
import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.lynx.types.structural._
import org.grapheco.lynx.types.property.LynxString
import org.grapheco.lynx.types.time.LynxDate
import org.grapheco.lynx.runner.{NodeFilter, RelationshipFilter}
import org.grapheco.pandadb.facade._
import org.grapheco.pandadb.facade.GraphFacade
import org.grapheco.pandadb.util.{Logging, TimeUtil}
import org.junit.{After, BeforeClass, Test}

object GraphFacadeIndexTest1 extends Logging {




  def timeC(f: =>Any,c:Int): Unit ={
    f
    var num = 0L
    for(item <- 1 to c){
      val tempNum = TimeUtil.timeConsume("",f)
      num+=tempNum
    }
    logger.info("耗时 "+TimeUtil.millsSecond2Time(num/c))
  }
 //renhao/bigdata123
  def main(args: Array[String]): Unit = {
    //  var dbPath = "/data/renhao/ldbc1000/ldbc1000.db_beifen"
    //  var dbPath = "/data/renhao/ldbc300_db/ldbc300.db"
    //  var dbPath = "/home/renhao/projects/pandadb-v0.4/tools/client/testSpace/testBase"
    val dbPath = "/data/renhao/ldbc_testTime/ldbc1.db"
//    PandaInstanceContext.setESHostName("10.0.82.141")
//    PandaInstanceContext.setESPort(9200)
    val db: GraphFacade = GraphDatabaseBuilder.newEmbeddedDatabase(dbPath)
//    TimeUtil.enableTiming=true
//    TimeUtil.timing("1",m1(db))
    db.cypher(
      """
        |create index on :person(birthday)
        |""".stripMargin).show()
    db.close()
    db.close()
  }

//  create index on :person(birthday)
  def m1(db: GraphFacade): Unit = {
    db.cypher(
        """
          |match (n:person) return n limit 5
          |""".stripMargin,Map.empty[String, Any])
      .show(300)
    db.close()
  }

}
