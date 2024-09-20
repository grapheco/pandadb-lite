package org.grapheco.pandadb.util
import org.grapheco.pandadb.PandaInstanceContext

import java.net.InetAddress
import scala.language.postfixOps
object IPRangeChecker {

  private val ipWhiteListRangeMap: List[(BigInt, BigInt)] = PandaInstanceContext.getClientIPWhiteList.map {ipRange =>
    val rangeParts = ipRange.split("/")
    var prefixLength: Int = 0
    var baseIp: String = null
    var baseIpBigInt: BigInt = null
    try {
      prefixLength = rangeParts(1).toInt
      baseIp = rangeParts(0)
      baseIpBigInt = BigInt(1, InetAddress.getByName(baseIp).getAddress)
    } catch {
      case _: Exception => throw new Exception("ill-formatted clientIPWhiteList in PandaDB configure file")
    }
    val totalBits = if (baseIp.contains(":")) 128 else 32
    val mask = BigInt("1" * prefixLength + "0" * (totalBits - prefixLength), 2)
    (baseIpBigInt, mask)
  }

  // 判断是否在 IP 段范围内
  def isIpInWhiteList(ip: InetAddress): Boolean = {
    if (ipWhiteListRangeMap.isEmpty) return true
    val ipBigInt = BigInt(1, ip.getAddress)
    ipWhiteListRangeMap.exists(pair => {(ipBigInt & pair._2) == ( pair._1 & pair._2)})
  }
}
