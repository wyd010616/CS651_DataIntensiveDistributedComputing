package ca.uwaterloo.cs451.a2

import io.bespin.scala.util.Tokenizer

import org.apache.log4j._
import org.apache.hadoop.fs._
import org.apache.spark.SparkContext
import org.apache.spark.SparkConf
import org.rogach.scallop._


// // config for PMI task
// class PMIConf(args: Seq[String]) extends ScallopConf(args) {
//   mainOptions = Seq(input, output, reducers)
//   val input = opt[String](descr = "input path", required = true)
//   val output = opt[String](descr = "output path", required = true)
//   val reducers = opt[Int](descr = "number of reducers", required = false, default = Some(1))
//   val threshold = opt[Int](descr = "threshold", required = false, default = Some(1))
//   verify()
// }

object StripesPMI extends  Tokenizer {
  val log = Logger.getLogger(getClass().getName())

  def main(argv: Array[String]) {
    val args = new PMIConf(argv)

    log.info("Input: " + args.input())
    log.info("Output: " + args.output())
    log.info("Number of reducers: " + args.reducers())
    log.info("Threshold: " + args.threshold())

    val conf = new SparkConf().setAppName("StripesPMI")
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
      // map to (word1, (word2->1)), (word1, (word2->1)), (word1, (word3->1)),..., (word2, (word1->1)) list
      .flatMap(line => {
        val tokens = tokenize(line)
        val tokensDedup = tokens.take(Math.min(MAX_WORD_NUM, tokens.length)).distinct
        if (tokensDedup.length > 1)
            tokensDedup.flatMap(prev => {
              // map function traverse all items include current word(prev)
              tokensDedup.flatMap(cur => if (!cur.equals(prev)) List((prev, Map[String, Int](cur -> 1))) else List())
            })
        else
          List()
       })
       // (word1, [(word1, (word2, 1), (word1, (word3, 1)), ...)])
    //   .groupBy(_._1)
    //   // tuples:(word1, (coWord1,1)), (word1, (coWord2,1)), ...
    //   .map { case (word, tuples) =>{
    //     val mergedMap = tuples
    //     .flatMap(_._2) // flatten to List[(coWord, 1)] of all coWords, e.g. for word1: [(coWord1,1),(coWord1, 1), (coWord2, 1),...]
    //     .groupBy(_._1) // group by the co-occurring word : (coWord1, [(coWord1, 1),(coWord1, 1),...]) , ...
    //     .map { case (coWord, counts) =>
    //         (coWord, counts.size) // sum the counts for each coWord, co-occurrence
    //     }
    //     (word, mergedMap)}
    //    }
       .reduceByKey((stripe1, stripe2) => stripe1 ++ stripe2.map{ case (k, v) => k -> (v + stripe1.getOrElse(k, 0)) })
       .map{case (x, stripe) => {
        // map stripe(y, xyNum) to (y, (PMI, xyNUM))
         val yStripe = stripe
            .filter(pair => pair._2 >= broadcastThreshold.value)
            .map{
            case (y, xyNUM) => {
                val xNUM = broadcastWcMap.value(x).toDouble
                val yNUM = broadcastWcMap.value(y).toDouble
                val lineNUM = broadcastLineNum.value.toDouble
                val numerator = xyNUM.toDouble / lineNUM
                val denominator = (xNUM / lineNUM) * (yNUM / lineNUM)
                val pmi = Math.log10 (numerator / denominator )
                (y, (pmi, xyNUM))
            }
        }
        (x, yStripe)
       }}.filter{ case (_, stripe) => stripe.nonEmpty }
    pmiTask.saveAsTextFile(args.output())
  }
}

