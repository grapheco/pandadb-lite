package org.grapheco.pandadb.ldbc.performance

import org.grapheco.pandadb.exception.{LabelNotFoundException, PandaDBException}
import org.grapheco.pandadb.ldbc.performance.Tools.printTimeCalculateResult
import org.grapheco.pandadb.store.relationship.{RelationshipStoreAPI, StoredRelationship}
import org.grapheco.pandadb.util.Logging

import scala.collection.mutable.ArrayBuffer

/**
 * @program: PandaDB-Embedded
 * @description:
 * @author: LiamGao
 * @create: 2022-03-24 17:51
 */
class RelationPerformance(relationshipStoreAPI: RelationshipStoreAPI) extends Logging{
  private var startTime: Long = _
  private val costArray: ArrayBuffer[Long] = ArrayBuffer.empty
  private val relationshipStore = relationshipStoreAPI.beginTransaction()


  def run(): Unit ={
    val rels = prepareRelationData()
    logger.info("+++++++++++Start [findInRelationTest] Test+++++++++++")
    findInRelationTest(rels)

    logger.info("+++++++++++Start [getRelationByIdTest] Test+++++++++++")
    getRelationByIdTest(rels)

    logger.info("+++++++++++Start [updateRelationTest] Test+++++++++++")
    updateRelationTest(rels)

    logger.info("+++++++++++Start [addAndDeleteRelation] Test+++++++++++")
    addAndDeleteRelation(rels)
    relationshipStore.commit()
    relationshipStore.close()
  }

  private def prepareRelationData(): Array[StoredRelationship] ={
    val _relationLabels = relationshipStore.allRelationTypes()
    logger.info(s"all relation types: [${_relationLabels.mkString(",")}]")
    val testInRelationData: ArrayBuffer[StoredRelationship] = ArrayBuffer.empty
    _relationLabels.foreach(rType => {
      val tId = relationshipStore.getRelationTypeId(rType)
      if (tId.isDefined){
        val rId = relationshipStore.getRelationIdsByRelationType(tId.get).next()
        val r = relationshipStore.getRelationById(rId)
        testInRelationData.append(r.get)
      }
      else throw new LabelNotFoundException(s"no such relation type: $rType")
    })
    testInRelationData.toArray
  }

  private def getRelationByIdTest(data: Array[StoredRelationship]): Unit ={
    data.foreach(r => {
      testTemplate(() => relationshipStore.getRelationById(r.id).get)
    })
    printTimeCalculateResult(costArray.toArray, "getRelationById")
    costArray.clear()
    println()
  }
  private def findInRelationTest(data: Array[StoredRelationship]): Unit ={
    data.foreach(r => {
      testTemplate(() => {
        val res = relationshipStore.findInRelations(r.to, Option(r.typeId)).slice(0, 10).toArray
      })
    })
    printTimeCalculateResult(costArray.toArray, "findInRelations")
    costArray.clear()
    println()
  }
  private def updateRelationTest(data: Array[StoredRelationship]): Unit ={
    data.foreach(r => {
      testTemplate(() => relationshipStore.relationSetProperty(r.id, 233, "test relation property set"))
    })
    printTimeCalculateResult(costArray.toArray, "relationSetProperty")
    costArray.clear()
    println()

    data.foreach(r => {
      testTemplate(() => relationshipStore.relationRemoveProperty(r.id, 233))
    })
    printTimeCalculateResult(costArray.toArray, "relationRemoveProperty")
    costArray.clear()
    println()
  }

  private def addAndDeleteRelation(data: Array[StoredRelationship]): Unit ={
    data.foreach(r => {
      testTemplate(() => relationshipStore.deleteRelation(r.id))
    })
    printTimeCalculateResult(costArray.toArray, "deleteRelation")
    costArray.clear()
    println()

    data.foreach(r => {
      testTemplate(() => relationshipStore.addRelation(r))
    })
    printTimeCalculateResult(costArray.toArray, "addRelation")
    costArray.clear()
    println()
  }


  private def testTemplate(f: () => Unit): Unit ={
    startTime = System.nanoTime()
    f()
    val cost = System.nanoTime() - startTime
    costArray.append(cost)
  }
}
