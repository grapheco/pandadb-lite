package org.grapheco.pandadb

import com.github.yitter.contract.IdGeneratorOptions
import com.github.yitter.idgen.YitIdHelper

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 17:48 2022/4/12
 * @Modified By:
 */
class SnowIdGenerator {
  val options = new IdGeneratorOptions(1)
  YitIdHelper.setIdGenerator(options)

  def nextId: Long = YitIdHelper.nextId()

}
