package ca.uwaterloo.cs451.a2

import io.bespin.scala.util.Tokenizer

import org.apache.log4j._
import org.apache.hadoop.fs._
import org.apache.spark.SparkContext
import org.apache.spark.SparkConf
import org.rogach.scallop._
import org.apache.spark.Partitioner


// config for Bigram task
class BigramConf(args: Seq[String]) extends ScallopConf(args) {
  mainOptions = Seq(input, output, reducers)
  val input = opt[String](descr = "input path", required = true)
  val output = opt[String](descr = "output path", required = true)
  val reducers = opt[Int](descr = "number of reducers", required = false, default = Some(1))
  verify()
}


//reference: http://codingjunkie.net/spark-secondary-sort/
class MyPartitioner(partitions: Int) extends Partitioner {
  override def numPartitions: Int = partitions
  override def getPartition(key: Any) : Int = {
    val k = key.asInstanceOf[(String, String)]
    ((k._1.hashCode() & Integer.MAX_VALUE) % numPartitions)
  }

  override def equals(other: Any): Boolean = other match {
    case partitioner: MyPartitioner =>
      partitioner.numPartitions == numPartitions
    case _ =>
      false
  }
}

object ComputeBigramRelativeFrequencyPairs extends  Tokenizer {
  val log = Logger.getLogger(getClass().getName())

  def main(argv: Array[String]) {
    val args = new BigramConf(argv)

    log.info("Input: " + args.input())
    log.info("Output: " + args.output())
    log.info("Number of reducers: " + args.reducers())

    val conf = new SparkConf().setAppName("Compute Bigram Relative Frequency Pairs")
    val sc = new SparkContext(conf)

    val outputDir = new Path(args.output())
    FileSystem.get(sc.hadoopConfiguration).delete(outputDir, true)

    // define parameters
    val textFile = sc.textFile(args.input())

    // Bigram Relative Frequency Pairs
    val BiPairsTask = textFile
      // map to words list
      .flatMap(line => {
        val tokens = tokenize(line)
        // 
        if (tokens.length > 1) tokens.sliding(2).flatMap(p => List( (p(0), p(1)), (p(0), "*") )) else List()
      })
      // map bi-pair to (bi-pair, 1)
      .map(bigram => (bigram, 1))
      // sum up
      .reduceByKey(_ + _)
      .repartitionAndSortWithinPartitions(new MyPartitioner(args.reducers()))
      // calculate bigram relative frequency
      .mapPartitions( partition => {
        var marginal = 0.0f
        partition.map{
          case (bigram, cnt) => {
            if (bigram._2.equals("*")){
              marginal = cnt.toFloat
              (bigram, cnt.toFloat)
            } 
            else{
              val freq = cnt.toFloat / marginal
              (bigram, freq)
            }  
          }
        }
      })
    BiPairsTask.saveAsTextFile(args.output())
  }
}