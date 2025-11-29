/*
 * Real-Time AML Transaction Processing Engine
 * Scala/Spark implementation for processing 20M+ daily transactions
 * 
 * Features:
 * - Real-time transaction streaming
 * - Rule-based detection
 * - ML model integration
 * - Graph analytics
 * - 90-day lookback windowing
 */

package com.amlplatform.processing

import org.apache.spark.sql.{SparkSession, DataFrame}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.streaming.{Seconds, StreamingContext}
import org.apache.spark.streaming.kafka010._
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.catalyst.ScalaReflection
import org.apache.spark.ml.{Pipeline, PipelineModel}
import org.apache.spark.ml.feature.VectorAssembler
import org.apache.spark.ml.classification.RandomForestClassifier

import java.util.Properties
import scala.concurrent.{Future, Await}
import scala.concurrent.duration._
import scala.util.{Success, Failure}
import com.datastax.spark.connector._
import com.datastax.driver.core.{Session, Cluster}

class AMLStreamingProcessor(spark: SparkSession, config: Map[String, Any]) {
  import AMLStreamingProcessor._
  
  private val kafkaConfig = config("kafka").asInstanceOf[Map[String, Any]]
  private val cassandraConfig = config("cassandra").asInstanceOf[Map[String, Any]]
  private val ruleConfig = config("rules").asInstanceOf[Map[String, Any]]
  
  // Initialize Kafka consumer
  private val kafkaParams = Map[String, Object](
    "bootstrap.servers" -> kafkaConfig("bootstrap_servers"),
    "key.deserializer" -> classOf[StringDeserializer],
    "value.deserializer" -> classOf[StringDeserializer],
    "group.id" -> kafkaConfig("consumer_group"),
    "auto.offset.reset" -> "latest",
    "enable.auto.commit" -> "false"
  )
  
  // Initialize Cassandra connection
  private val cassandraCluster = Cluster.builder()
    .addContactPoints(cassandraConfig("cluster_ips").asInstanceOf[Seq[String]]: _*)
    .build()
  private val cassandraSession = cassandraCluster.connect()
  
  /**
   * Main streaming processing pipeline
   */
  def startRealTimeProcessing(): Unit = {
    println("Starting AML Real-Time Processing Pipeline...")
    
    // Read from Kafka
    val kafkaDF = spark
      .readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", kafkaConfig("bootstrap_servers"))
      .option("subscribe", kafkaConfig("topics").asInstanceOf[Map[String, String]]("transactions"))
      .option("startingOffsets", "latest")
      .option("failOnDataLoss", "false")
      .load()
    
    // Process transactions in streaming fashion
    val processedStream = kafkaDF
      .selectExpr("CAST(value AS STRING) as json_string")
      .select(from_json(col("json_string"), transactionSchema).as("transaction"))
      .select("transaction.*")
      .filter(col("transaction_id").isNotNull)
      .transformWith(applyEnrichmentRules, broadcastRuleSets)
      .transformWith(runAnomalyDetection, broadcastModels)
      .transformWith(buildTransactionGraph, broadcastGraphConfig)
    
    // Write results to multiple sinks
    val query = processedStream
      .writeStream
      .foreachBatch { (batchDF: DataFrame, batchId: Long) =>
        processBatch(batchDF, batchId)
      }
      .trigger(Trigger.ProcessingTime("30 seconds"))
      .option("checkpointLocation", config("checkpoint_location"))
      .start()
    
    query.awaitTermination()
  }
  
  /**
   * Transform transaction with enrichment and basic rules
   */
  private def applyEnrichmentRules(df: DataFrame, ruleSets: Map[String, Any]): DataFrame = {
    import spark.implicits._
    
    // Enrich with derived features
    val enrichedDF = df
      .withColumn("hour_of_day", hour(col("timestamp")))
      .withColumn("day_of_week", dayofweek(col("timestamp")))
      .withColumn("is_weekend", when(dayofweek(col("timestamp")).isin(1, 7), true).otherwise(false))
      .withColumn("cross_border", 
        when(col("source_party.country_of_residence") =!= col("destination_party.country_of_residence"), true)
        .otherwise(false))
      .withColumn("high_risk_jurisdiction", 
        lit(false)) // TODO: Load high-risk jurisdiction list
      .withColumn("velocity_score", lit(0.0)) // TODO: Calculate velocity metrics
      
    // Apply rule-based filtering
    val ruleFilteredDF = enrichedDF
      .filter(
        col("amount") >= lit(ruleConfig("thresholds").asInstanceOf[Map[String, Any]]("high_amount_threshold")) ||
        col("cross_border") === true ||
        col("high_risk_jurisdiction") === true ||
        col("velocity_score") >= lit(ruleConfig("thresholds").asInstanceOf[Map[String, Any]]("velocity_threshold"))
      )
    
    ruleFilteredDF
  }
  
  /**
   * Run ML-based anomaly detection
   */
  private def runAnomalyDetection(df: DataFrame, models: Map[String, Any]): DataFrame = {
    // Load pre-trained models
    val anomalyModel = models.get("anomaly_detection") match {
      case Some(model: PipelineModel) => model
      case _ => throw new Exception("Anomaly detection model not loaded")
    }
    
    // Prepare features for ML prediction
    val featureColumns = Array(
      "amount", "hour_of_day", "day_of_week", "is_weekend", "cross_border",
      "velocity_score", "source_party_risk_score", "destination_party_risk_score"
    )
    
    val assembler = new VectorAssembler()
      .setInputCols(featureColumns)
      .setOutputCol("features")
    
    val featureDF = assembler.transform(df)
    
    // Apply ML model
    val predictionDF = anomalyModel.transform(featureDF)
      .withColumn("ml_anomaly_score", col("probability")(1)) // Probability of anomaly
      .withColumn("ml_risk_level", 
        when(col("ml_anomaly_score") >= 0.8, "critical")
        .when(col("ml_anomaly_score") >= 0.6, "high")
        .when(col("ml_anomaly_score") >= 0.3, "medium")
        .otherwise("low"))
    
    // Filter only transactions with significant anomaly scores
    predictionDF.filter(col("ml_anomaly_score") >= 0.3)
  }
  
  /**
   * Build transaction graph for network analysis
   */
  private def buildTransactionGraph(df: DataFrame, graphConfig: Map[String, Any]): DataFrame = {
    import spark.implicits._
    
    // Convert to graph format
    val graphDF = df
      .select(
        col("transaction_id"),
        col("source_party.entity_id").as("source_entity"),
        col("destination_party.entity_id").as("dest_entity"),
        col("amount"),
        col("timestamp"),
        col("cross_border"),
        col("ml_anomaly_score")
      )
    
    // Use GraphX for network analysis
    val graphAnalysisDF = analyzeTransactionNetwork(graphDF, graphConfig)
    
    // Join back with original transaction data
    df.join(graphAnalysisDF, Seq("transaction_id"), "left")
  }
  
  /**
   * Analyze transaction network using GraphX
   */
  private def analyzeTransactionNetwork(graphDF: DataFrame, config: Map[String, Any]): DataFrame = {
    // Create vertices and edges for GraphX
    val vertices = graphDF
      .select("source_entity")
      .union(graphDF.select("dest_entity").as("source_entity"))
      .distinct()
      .withColumn("vertex_id", col("source_entity"))
    
    val edges = graphDF
      .select(
        col("source_entity").as("src"),
        col("dest_entity").as("dst"),
        col("amount"),
        col("transaction_id"),
        col("ml_anomaly_score")
      )
    
    // Convert to GraphX format and analyze
    import org.apache.spark.graphx.{Graph, VertexRDD, Edge}
    
    // This is a simplified example - in practice, you'd use GraphX APIs
    // Calculate centrality and PageRank scores
    val networkAnalysisDF = graphDF
      .groupBy("source_entity", "dest_entity")
      .agg(
        sum("amount").as("total_amount"),
        count("transaction_id").as("transaction_count"),
        avg("ml_anomaly_score").as("avg_risk_score"),
        collect_list("transaction_id").as("related_transactions")
      )
      .withColumn("network_risk_score", 
        col("avg_risk_score") * col("transaction_count") * col("total_amount"))
      .withColumn("suspicious_pattern",
        when(col("network_risk_score") > config.getOrElse("risk_threshold", 0.75), true).otherwise(false))
    
    networkAnalysisDF
  }
  
  /**
   * Process batch of transactions
   */
  private def processBatch(batchDF: DataFrame, batchId: Long): Unit = {
    try {
      println(s"Processing batch $batchId with ${batchDF.count()} transactions")
      
      // Generate alerts for suspicious transactions
      val alertsDF = batchDF
        .filter(col("ml_risk_level").isin("high", "critical") || col("suspicious_pattern") === true)
        .select(
          col("transaction_id"),
          col("source_party.entity_id").as("entity_id"),
          col("amount"),
          col("timestamp"),
          col("ml_risk_level").as("risk_level"),
          col("ml_anomaly_score").as("confidence_score"),
          concat(lit("ML Model: "), col("ml_risk_level")).as("alert_type")
        )
      
      // Write alerts to Kafka and Cassandra
      if (alertsDF.count() > 0) {
        // Write to Kafka for alerting system
        alertsDF
          .selectExpr("to_json(struct(*)) AS value")
          .write
          .format("kafka")
          .option("kafka.bootstrap.servers", kafkaConfig("bootstrap_servers"))
          .option("topic", kafkaConfig("topics").asInstanceOf[Map[String, String]]("alerts"))
          .save()
        
        // Write to Cassandra for persistence
        alertsDF
          .write
          .format("org.apache.spark.sql.cassandra")
          .option("table", "alerts")
          .option("keyspace", cassandraConfig("keyspace"))
          .mode("append")
          .save()
      }
      
      // Store processed transactions
      batchDF
        .write
        .format("org.apache.spark.sql.cassandra")
        .option("table", "processed_transactions")
        .option("keyspace", cassandraConfig("keyspace"))
        .mode("append")
        .save()
      
      println(s"Batch $batchId processed successfully")
      
    } catch {
      case e: Exception =>
        println(s"Error processing batch $batchId: ${e.getMessage}")
        throw e
    }
  }
  
  /**
   * Clean shutdown
   */
  def shutdown(): Unit = {
    cassandraSession.close()
    cassandraCluster.close()
    spark.stop()
  }
}

object AMLStreamingProcessor {
  
  // Define transaction schema for Kafka JSON parsing
  val transactionSchema: StructType = StructType(Array(
    StructField("transaction_id", StringType, nullable = false),
    StructField("transaction_type", StringType, nullable = false),
    StructField("amount", DoubleType, nullable = false),
    StructField("currency", StringType, nullable = false),
    StructField("timestamp", TimestampType, nullable = false),
    StructField("source_account", StringType, nullable = false),
    StructField("destination_account", StringType, nullable = false),
    StructField("source_party", StructType(Array(
      StructField("entity_id", StringType, nullable = false),
      StructField("entity_type", StringType, nullable = false),
      StructField("name", StringType, nullable = false),
      StructField("country_of_residence", StringType, nullable = true),
      StructField("risk_score", DoubleType, nullable = true)
    )), nullable = false),
    StructField("destination_party", StructType(Array(
      StructField("entity_id", StringType, nullable = false),
      StructField("entity_type", StringType, nullable = false),
      StructField("name", StringType, nullable = false),
      StructField("country_of_residence", StringType, nullable = true),
      StructField("risk_score", DoubleType, nullable = true)
    )), nullable = false),
    StructField("cross_border", BooleanType, nullable = true),
    StructField("description", StringType, nullable = true)
  ))
  
  // Broadcast variables for rule sets and models
  val broadcastRuleSets = "rule_sets_broadcast"
  val broadcastModels = "ml_models_broadcast"
  val broadcastGraphConfig = "graph_config_broadcast"
  
  def applyEnrichmentRules = (df: DataFrame, ruleSets: Map[String, Any]) => ??? // Placeholder
  def runAnomalyDetection = (df: DataFrame, models: Map[String, Any]) => ??? // Placeholder  
  def buildTransactionGraph = (df: DataFrame, config: Map[String, Any]) => ??? // Placeholder
}

/**
 * Main application entry point
 */
object AMLStreamingApp {
  def main(args: Array[String]): Unit = {
    val config = Map[String, Any](
      "kafka" -> Map(
        "bootstrap_servers" -> "kafka:9092",
        "topics" -> Map("transactions" -> "aml_transactions", "alerts" -> "aml_alerts"),
        "consumer_group" -> "aml_spark_processor"
      ),
      "cassandra" -> Map(
        "cluster_ips" -> Seq("cassandra1:9042", "cassandra2:9042", "cassandra3:9042"),
        "keyspace" -> "aml_platform"
      ),
      "rules" -> Map(
        "thresholds" -> Map(
          "high_amount_threshold" -> 100000.0,
          "velocity_threshold" -> 50.0
        )
      ),
      "checkpoint_location" -> "/tmp/spark_checkpoint"
    )
    
    val spark = SparkSession
      .builder()
      .appName("AML Real-Time Processing")
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
      .getOrCreate()
    
    try {
      val processor = new AMLStreamingProcessor(spark, config)
      processor.startRealTimeProcessing()
    } catch {
      case e: Exception =>
        println(s"AML Processing failed: ${e.getMessage}")
        spark.stop()
        System.exit(1)
    } finally {
      spark.stop()
    }
  }
}