package org.grapheco.pandadb.store.storage

import org.grapheco.pandadb.exception.{ConfigException, PandaDBException}
import org.grapheco.pandadb.util.Logging
import org.rocksdb.{BlockBasedTableConfig, BloomFilter, CompactionStyle, CompressionType, LRUCache, Options}

import java.io.{BufferedInputStream, File, FileInputStream}
import java.util.Properties
import scala.collection.JavaConverters._

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 9:37 下午 2022/1/31
 * @Modified By:
 */
class RocksDBConfigBuilder(rocksFile: Option[File]) extends Logging{
  implicit def strToBoolean(str: String) = str.toBoolean

  val options: Options = new Options()
  val tableConfig = new BlockBasedTableConfig()

  def init(): Unit = {
    tableConfig.setFilterPolicy(new BloomFilter(15, false))
      .setBlockSize(16L * 1024L)
      .setBlockCache(new LRUCache(1024L * 1024L * 1024L * 10))
      .setCacheIndexAndFilterBlocks(true)

    options
      .setWalTtlSeconds(86400) // Set the survival time of wal to one day
      .setWalSizeLimitMB(1024)
      .setTableFormatConfig(tableConfig)
      .setCreateIfMissing(true)
      .setCompressionType(CompressionType.LZ4_COMPRESSION)
      .setCompactionStyle(CompactionStyle.LEVEL)
      .setDisableAutoCompactions(false) // true will invalid the compaction trigger, maybe
      .setOptimizeFiltersForHits(false) // true will not generate BloomFilter for L0.
      .setMaxBackgroundJobs(4)
      .setMaxWriteBufferNumber(8)
      .setSkipCheckingSstFileSizesOnDbOpen(true)
      .setLevelCompactionDynamicLevelBytes(true)
      .setAllowConcurrentMemtableWrite(true)
      .setCompactionReadaheadSize(2 * 1024 * 1024L)
      .setMaxOpenFiles(-1)
      .setUseDirectIoForFlushAndCompaction(true) // maybe importer use
      .setWriteBufferSize(256L * 1024L * 1024L)
      .setMinWriteBufferNumberToMerge(2) // 2 or 3 better performance
      .setLevel0FileNumCompactionTrigger(10) // level0 file num = 10, compression l0->l1 start.(invalid, why???);level0 size=256M * 3 * 10 = 7G
      .setLevel0SlowdownWritesTrigger(20)
      .setLevel0StopWritesTrigger(40)
      .setMaxBytesForLevelBase(256L * 1024L * 1024L * 2 * 10L) // total size of level1(same as level0)
      .setMaxBytesForLevelMultiplier(10)
      .setTargetFileSizeBase(256L * 1024L * 1024L) // maxBytesForLevelBase / 10 or 15
      .setTargetFileSizeMultiplier(2)
      .setEnableBlobFiles(true) // enable key-value separation
      .setBlobFileSize(1024*1024*500) // Key value separation threshold 500MB
  }

  def getOptions(): Options = if(rocksFile.nonEmpty){
    logger.debug("read setting file")
    val prop = new Properties()
    val is = new BufferedInputStream(new FileInputStream(rocksFile.get))
    prop.load(is)
    val settings = prop.asScala
    logger.debug(s"settings nums: ${settings.size}")

    val options: Options = new Options()
    val tableConfig = new BlockBasedTableConfig()
    var bloomFilterBits = 10

    val keys = prop.keySet().asScala.map(x => x.toString)

    keys.foreach {
      case "tableConfig.setBlockSize" => {
        tableConfig.setBlockSize(prop.getProperty("tableConfig.setBlockSize").toLong)
      }
      case "tableConfig.setBlockCache" => {
        val num = prop.getProperty("tableConfig.setBlockCache").toLong
        tableConfig.setBlockCache(new LRUCache(num))
      }
      case "tableConfig.setCacheIndexAndFilterBlocks" => {
        tableConfig.setCacheIndexAndFilterBlocks(prop.getProperty("tableConfig.setCacheIndexAndFilterBlocks"))
      }
      case "tableConfig.setPinL0FilterAndIndexBlocksInCache" => {
        tableConfig.setPinL0FilterAndIndexBlocksInCache(prop.getProperty("tableConfig.setPinL0FilterAndIndexBlocksInCache"))
      }
      case "tableConfig.bloomFilterBits" => {
        bloomFilterBits = prop.getProperty("tableConfig.bloomFilterBits").toInt
      }
      ///////////////////
      case "options.setCreateIfMissing" => {
        options.setCreateIfMissing(prop.getProperty("options.setCreateIfMissing"))
      }
      case "options.setCompressionType" => {
        val compressionType = {
          val str = prop.getProperty("options.setCompressionType")
          str match {
            case "BZLIB2_COMPRESSION" => CompressionType.BZLIB2_COMPRESSION
            case "DISABLE_COMPRESSION_OPTION" => CompressionType.DISABLE_COMPRESSION_OPTION
            case "LZ4_COMPRESSION" => CompressionType.LZ4_COMPRESSION
            case "LZ4HC_COMPRESSION" => CompressionType.LZ4HC_COMPRESSION
            case "NO_COMPRESSION" => CompressionType.NO_COMPRESSION
            case "SNAPPY_COMPRESSION" => CompressionType.SNAPPY_COMPRESSION
            case "XPRESS_COMPRESSION" => CompressionType.XPRESS_COMPRESSION
            case "ZLIB_COMPRESSION" => CompressionType.ZLIB_COMPRESSION
            case "ZSTD_COMPRESSION" => CompressionType.ZSTD_COMPRESSION
            case s => throw new PandaDBException(s"not support $s config settings")
          }
        }
        options.setCompressionType(compressionType)
      }
      case "options.setCompactionStyle" =>{
        val str = prop.getProperty("options.setCompactionStyle")
        str match {
          case "LEVEL" => options.setCompactionStyle(CompactionStyle.LEVEL)
          case "FIFO" => options.setCompactionStyle(CompactionStyle.FIFO)
          case "NONE" => options.setCompactionStyle(CompactionStyle.NONE)
          case "UNIVERSAL" => options.setCompactionStyle(CompactionStyle.UNIVERSAL)
          case _ => options.setCompactionStyle(CompactionStyle.LEVEL)
        }
      }
      case "options.setOptimizeFiltersForHits()" => {
        options.setOptimizeFiltersForHits(prop.getProperty("options.setOptimizeFiltersForHits()"))
      }
      case "options.setDisableAutoCompactions" => {
        options.setDisableAutoCompactions(prop.getProperty("options.setDisableAutoCompactions"))
      }
      case "options.setOptimizeFiltersForHits" => {
        options.setOptimizeFiltersForHits(prop.getProperty("options.setOptimizeFiltersForHits"))
      }
      case "options.setSkipCheckingSstFileSizesOnDbOpen" => {
        options.setSkipCheckingSstFileSizesOnDbOpen(prop.getProperty("options.setSkipCheckingSstFileSizesOnDbOpen"))
      }
      case "options.setLevelCompactionDynamicLevelBytes" => {
        options.setLevelCompactionDynamicLevelBytes(prop.getProperty("options.setLevelCompactionDynamicLevelBytes"))
      }
      case "options.setAllowConcurrentMemtableWrite" => {
        options.setAllowConcurrentMemtableWrite(prop.getProperty("options.setAllowConcurrentMemtableWrite"))
      }
      case "options.setMaxOpenFiles" => {
        options.setMaxOpenFiles(prop.getProperty("options.setMaxOpenFiles").toInt)
      }
      case "options.setCompactionReadaheadSize" => {
        options.setCompactionReadaheadSize(prop.getProperty("options.setCompactionReadaheadSize").toLong)
      }
      case "options.setWriteBufferSize" => {
        options.setWriteBufferSize(prop.getProperty("options.setWriteBufferSize").toLong)
      }
      case "options.setMinWriteBufferNumberToMerge" => {
        options.setMinWriteBufferNumberToMerge(prop.getProperty("options.setMinWriteBufferNumberToMerge").toInt)
      }
      case "options.setMaxBackgroundJobs" => {
        options.setMaxBackgroundJobs(prop.getProperty("options.setMaxBackgroundJobs").toInt)
      }
      case "options.setMaxFileOpeningThreads" => {
        options.setMaxFileOpeningThreads(prop.getProperty("options.setMaxFileOpeningThreads").toInt)
      }
      case "options.setMaxWriteBufferNumber" => {
        options.setMaxWriteBufferNumber(prop.getProperty("options.setMaxWriteBufferNumber").toInt)
      }
      case "options.setLevel0FileNumCompactionTrigger" => {
        options.setLevel0FileNumCompactionTrigger(prop.getProperty("options.setLevel0FileNumCompactionTrigger").toInt)
      }
      case "options.setLevel0SlowdownWritesTrigger" => {
        options.setLevel0SlowdownWritesTrigger(prop.getProperty("options.setLevel0SlowdownWritesTrigger").toInt)
      }
      case "options.setLevel0StopWritesTrigger" => {
        options.setLevel0StopWritesTrigger(prop.getProperty("options.setLevel0StopWritesTrigger").toInt)
      }
      case "options.setMaxBytesForLevelBase" => {
        options.setMaxBytesForLevelBase(prop.getProperty("options.setMaxBytesForLevelBase").toLong)
      }
      case "options.setMaxBytesForLevelMultiplier" => {
        options.setMaxBytesForLevelMultiplier(prop.getProperty("options.setMaxBytesForLevelMultiplier").toInt)
      }
      case "options.setTargetFileSizeBase" => {
        options.setTargetFileSizeBase(prop.getProperty("options.setTargetFileSizeBase").toLong)
      }
      case "options.setTargetFileSizeMultiplier" => {
        options.setTargetFileSizeMultiplier(prop.getProperty("options.setTargetFileSizeMultiplier").toInt)
      }

      case k => {
        throw new ConfigException(s"not support $k config setting")
      }
    }
    tableConfig.setFilterPolicy(new BloomFilter(bloomFilterBits, false))
    options.setTableFormatConfig(tableConfig)
    options
  }else {
    logger.debug("use default setting")
    options
  }

}
