package ca.uwaterloo.cs451.a2

import io.bespin.scala.util.Tokenizer

import org.apache.log4j._
import org.apache.hadoop.fs._
import org.apache.spark.SparkContext
import org.apache.spark.SparkConf
import org.rogach.scallop._


// config for PMI task
class PMIConf(args: Seq[String]) extends ScallopConf(args) {
  mainOptions = Seq(input, output, reducers)
  val input = opt[String](descr = "input path", required = true)
  val output = opt[String](descr = "output path", required = true)
  val reducers = opt[Int](descr = "number of reducers", required = false, default = Some(1))
  val threshold = opt[Int](descr = "threshold", required = false, default = Some(1))
  verify()
}

object PairsPMI extends  Tokenizer {
  val log = Logger.getLogger(getClass().getName())

  def main(argv: Array[String]) {
    val args = new PMIConf(argv)

    log.info("Input: " + args.input())
    log.info("Output: " + args.output())
    log.info("Number of reducers: " + args.reducers())
    log.info("Threshold: " + args.threshold())

    val conf = new SparkConf().setAppName("PairsPMI")
    val sc = new SparkContext(conf)

    val outputDir = new Path(args.output())
    FileSystem.get(sc.hadoopConfiguration).delete(outputDir, true)

    // define parameters
    val textFile = sc.textFile(args.input(), args.reducers())
    val LINE_NUM = textFile.count()
    val MAX_WORD_NUM = 40

    /* 
     * The flatMap operation is similar to map, 
     * but the function you provide should return a collection of elements rather than a single element. 
     * flatMap then "flattens" the collections from all the function calls into a single collection.
     */

    // word count task
    val wcTask = textFile
      // map to words list
      .flatMap(line => {
        val tokens = tokenize(line)
        if (tokens.length > 0) tokens.take(Math.min(MAX_WORD_NUM, tokens.length)).distinct else List()
      })
      // map word to (word, 1)
      .map(word => (word, 1))
      // sum up
      .reduceByKey(_ + _)
      .collectAsMap()
    
    // automatically broadcasts the common data needed by tasks within each stage
    val broadcastWcMap = sc.broadcast(wcTask)
    val broadcastThreshold = sc.broadcast(args.threshold())
    val broadcastLineNum = sc.broadcast(LINE_NUM)

    // PMI task
    val pmiTask = textFile
      // map to (word1, word2) pairs
      .flatMap( line => {
        val tokens = tokenize(line)
        val tokensDedup = tokens.take(Math.min(MAX_WORD_NUM, tokens.length)).distinct
        if (tokensDedup.length > 1)
            tokensDedup.flatMap(prev => {
              // map function traverse all items include current word(prev)
              tokensDedup.flatMap(cur => if (!cur.equals(prev)) List((prev, cur)) else List())
            })
        else
          List()
       })
       // map to (kvpair, 1)
       .map(kvpair => (kvpair, 1))
       // sum up
       .reduceByKey(_ + _)
       // check threshold
       // work the same
       .filter(pair => pair._2 >= broadcastThreshold.value)
      //  .filter{ case (_ , count) => count > broadcastThreshold.value }
       // calculate PMI 
      .map{case ((x, y), xyNUM) => {
          val xNUM = broadcastWcMap.value(x).toDouble
          val yNUM = broadcastWcMap.value(y).toDouble
          val lineNUM = broadcastLineNum.value.toDouble
          val numerator = xyNUM.toDouble / lineNUM
          val denominator = (xNUM / lineNUM) * (yNUM / lineNUM)
          val pmi = Math.log10 (numerator / denominator )
          ((x,y), (pmi, xyNUM))
       }}
    pmiTask.saveAsTextFile(args.output())
  }
}