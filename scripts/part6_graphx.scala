import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.graphx._
import org.apache.spark.graphx.lib.ShortestPaths
import org.apache.spark.rdd.RDD

object Part6GraphXAnalysis {
  def main(args: Array[String]): Unit = {
    val endpoint = sys.env.getOrElse("S3_ENDPOINT", "http://s3:8333")
    val accessKey = sys.env.getOrElse("AWS_ACCESS_KEY_ID", "any")
    val secretKey = sys.env.getOrElse("AWS_SECRET_ACCESS_KEY", "any")

    val spark = SparkSession.builder()
      .appName("Part6-GraphX-Scala")
      .config("spark.hadoop.fs.s3a.endpoint", endpoint)
      .config("spark.hadoop.fs.s3a.access.key", accessKey)
      .config("spark.hadoop.fs.s3a.secret.key", secretKey)
      .config("spark.hadoop.fs.s3a.path.style.access", "true")
      .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
      .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
      .getOrCreate()

    import spark.implicits._
    val sc = spark.sparkContext

    val stationsDF = spark.read.json("s3a://lake/bronze/ref/stations.json")
    val tripsDF = spark.read.parquet("s3a://lake/silver/trips_history/")

    val stationIds = stationsDF
      .select($"station_id", $"city", coalesce($"capacity", lit(0)).cast("long").as("capacity"))
      .filter($"station_id".isNotNull)
      .dropDuplicates("station_id")
      .rdd
      .zipWithIndex()
      .map { case (row, idx) => (row.getString(0), (idx, row.getString(1), row.getLong(2))) }
      .cache()

    val idMap: Map[String, VertexId] = stationIds
      .map { case (sid, (idx, _, _)) => (sid, idx) }
      .collectAsMap()
      .toMap

    val bcIdMap = sc.broadcast(idMap)

    val verticesRDD: RDD[(VertexId, (String, String, Long))] = stationIds.map {
      case (sid, (idx, city, cap)) => (idx, (sid, city, cap))
    }

    val edgesRDD: RDD[Edge[Long]] = tripsDF
      .filter($"start_station".isNotNull && $"end_station".isNotNull && $"start_station" =!= $"end_station")
      .groupBy($"start_station", $"end_station")
      .count()
      .rdd
      .flatMap { row =>
        val srcOpt = bcIdMap.value.get(row.getString(0))
        val dstOpt = bcIdMap.value.get(row.getString(1))
        val cnt = row.getLong(2)
        for (s <- srcOpt; d <- dstOpt) yield Edge(s, d, cnt)
      }

    val graph = Graph(verticesRDD, edgesRDD).cache()

    println("============================================================")
    println("PARTIE 6 : ANALYSE GRAPHX (SCALA)")

    println("1. Top 10 Stations par PageRank :")
    val ranks = graph.pageRank(0.0001).vertices
    val topRanks = ranks.join(verticesRDD).sortBy(_._2._1, ascending = false).take(10)
    topRanks.foreach { case (_, (rank, (sid, city, _))) =>
      println(f"   - Station $sid%-10s ($city%-10s) -> PageRank: $rank%.4f")
    }

    // Export PageRank Parquet pour comparaison avec GraphFrames
    val prDF = ranks.join(verticesRDD).map {
      case (vid, (rank, (sid, city, cap))) => (vid, sid, city, cap, rank)
    }.toDF("vertex_id", "station_id", "city", "capacity", "pagerank")
    prDF.write.mode("overwrite").partitionBy("city").parquet("s3a://lake/gold/graph_analysis/result_type=graphx_pagerank/")

    println("\n2. Composantes connexes :")
    val cc = graph.connectedComponents().vertices
    println("   Nombre de composantes connexes : " + cc.map(_._2).distinct().count())

    println("\n3. Degres (inDegrees / outDegrees) Top 5 :")
    graph.inDegrees.join(verticesRDD).sortBy(_._2._1, ascending = false).take(5).foreach {
      case (_, (deg, (sid, city, _))) => println(s"   - InDegree  $sid ($city) : $deg")
    }
    graph.outDegrees.join(verticesRDD).sortBy(_._2._1, ascending = false).take(5).foreach {
      case (_, (deg, (sid, city, _))) => println(s"   - OutDegree $sid ($city) : $deg")
    }

    println("\n4. Shortest Paths vers deux gares de reference (S-CAS-001 et S-CAS-002) :")
    val landmarks = Seq("S-CAS-001", "S-CAS-002").flatMap(idMap.get)
    if (landmarks.nonEmpty) {
      val sp = ShortestPaths.run(graph, landmarks).vertices
      sp.join(verticesRDD)
        .filter(_._2._2._2 == "Casablanca")
        .take(10)
        .foreach { case (_, (dists, (sid, _, _))) =>
          println(s"   - Station $sid -> distances gares : $dists")
        }
    } else {
      println("   - Aucune gare de reference S-CAS-001 / S-CAS-002 trouvee dans stations.json")
    }

    println("============================================================")
    spark.stop()
  }
}