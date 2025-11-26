
package ca.uwaterloo.cs451.a2

import io.bespin.scala.util.Tokenizer

import org.apache.log4j._
import org.apache.hadoop.fs._
import org.apache.spark.SparkContext
import org.apache.spark.SparkConf
import org.rogach.scallop._
import org.apache.spark.Partitioner


// config for Bigram task
// class BigramConf(args: Seq[String]) extends ScallopConf(args) {
//   mainOptions = Seq(input, output, reducers)
//   val input = opt[String](descr = "input path", required = true)
//   val output = opt[String](descr = "output path", required = true)
//   val reducers = opt[Int](descr = "number of reducers", required = false, default = Some(1))
//   verify()
// }


//reference: http://codingjunkie.net/spark-secondary-sort/
class PartitionerStripes(numParts: Int) extends Partitioner {
  override def numPartitions: Int = numParts
  override def getPartition(key: Any): Int = {
    val pair = key.asInstanceOf[(String)]
    (pair.hashCode() & Integer.MAX_VALUE) % numPartitions
  }
  override def equals(other: Any): Boolean = other match {
    case partitioner: PartitionerStripes =>
      partitioner.numPartitions == numPartitions
    case _ =>
      false
  }
}

object ComputeBigramRelativeFrequencyStripes extends  Tokenizer {
  val log = Logger.getLogger(getClass().getName())

  def main(argv: Array[String]) {
    val args = new BigramConf(argv)

    log.info("Input: " + args.input())
    log.info("Output: " + args.output())
    log.info("Number of reducers: " + args.reducers())

    val conf = new SparkConf().setAppName("Compute Bigram Relative Frequency Stripes")
    val sc = new SparkContext(conf)

    val outputDir = new Path(args.output())
    FileSystem.get(sc.hadoopConfiguration).delete(outputDir, true)

    // define parameters
    val textFile = sc.textFile(args.input())

    // Bigram Relative Frequency Pairs
    val BiStripesTask = textFile
      // map to words list
      .flatMap(line => {
        val tokens = tokenize(line)
        if (tokens.length > 1)
            tokens.sliding(2).flatMap(p => List((p(0), Map[String, Int](p(1)->1))))
        else List()
      })
      // sum up
      .reduceByKey((stripe1, stripe2) => stripe1 ++ stripe2.map{ case (k, v) => k -> (v + stripe1.getOrElse(k, 0)) })
      .repartitionAndSortWithinPartitions(new PartitionerStripes(args.reducers()))
      // calculate bigram relative frequency
      .mapPartitions( partition => {
        partition.map{
          case (key, co_cnt_lst) =>{
            var sum = 0.0f
            co_cnt_lst.foreach{ pair => sum += pair._2 }
            val stripe = co_cnt_lst.map{ case (term, cnt) => (term, cnt / sum) }
            (key, stripe)
          }}
      })
    BiStripesTask.saveAsTextFile(args.output())
  }
}