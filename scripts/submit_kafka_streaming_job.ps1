<#
==============================================================================
NỘP JOB SPARK STRUCTURED STREAMING <- KAFKA LÊN CỤM SPARK TRONG DOCKER (Windows)
==============================================================================
Dùng: .\scripts\submit_kafka_streaming_job.ps1 [tham số thêm cho job...]
  vd:  .\scripts\submit_kafka_streaming_job.ps1 --starting-offsets earliest
Yêu cầu: đã chạy  .\scripts\run_kafka_cluster.ps1 -WithSpark
Checkpoint mặc định: hdfs://namenode:9000/checkpoints/p05_kafka_streaming
==============================================================================
#>
$Bootstrap = if ($env:KAFKA_DOCKER_BOOTSTRAP) { $env:KAFKA_DOCKER_BOOTSTRAP } else { "kafka:9092,kafka-2:9092,kafka-3:9092" }

$SubmitArgs = @(
    "exec", "-it", "spark-master", "spark-submit",
    "--master", "spark://spark-master:7077",
    "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0",
    "--conf", "spark.jars.ivy=/tmp/.ivy2",
    "--conf", "spark.sql.shuffle.partitions=6",
    "--total-executor-cores", "2",
    "--executor-memory", "1g",
    "/opt/src/05_kafka_streaming_backbone/spark_kafka_streaming_job.py",
    "--bootstrap", $Bootstrap
) + $args

docker @SubmitArgs
