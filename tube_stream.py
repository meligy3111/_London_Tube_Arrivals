"""Project 19: live Kafka -> Spark Structured Streaming -> console."""
import argparse
from pathlib import Path
from pyspark.sql import SparkSession, functions as F, types as T
from rules import PROPS, THRESHOLD, WINDOW_MINUTES, WATERMARK_MINUTES

p = argparse.ArgumentParser()
p.add_argument('--broker', default='localhost:9092')
p.add_argument('--topic', default='tube-arrivals')
p.add_argument('--checkpoint', default='./checkpoints/tube19-v2')
p.add_argument('--offsets', choices=['earliest','latest'], default='earliest')
a = p.parse_args()
spark = (SparkSession.builder.appName('LondonTubeArrivals').master('local[*]')
         .config('spark.sql.session.timeZone','UTC')
         .config('spark.sql.shuffle.partitions','4').getOrCreate())
spark.sparkContext.setLogLevel('WARN')
schema = T.StructType([T.StructField('stationName',T.StringType()),
    T.StructField('lineName',T.StringType()), T.StructField('timeToStation',T.DoubleType()),
    T.StructField('timestamp',T.StringType())])
raw = (spark.readStream.format('kafka').option('kafka.bootstrap.servers',a.broker)
       .option('subscribe',a.topic).option('startingOffsets',a.offsets)
       .option('failOnDataLoss','true').load())
parsed = raw.select(F.from_json(F.col('value').cast('string'),schema).alias('j')).select('j.*')
valid = (parsed.withColumn('event_time',F.try_to_timestamp('timestamp'))
         .where(F.col('event_time').isNotNull() & F.col('timestamp').rlike(PROPS['timestamp']['pattern'])
                & F.col('timeToStation').between(0,THRESHOLD)
                & (F.col('timeToStation') == F.floor('timeToStation'))
                & F.col('lineName').rlike(PROPS['lineName']['pattern'])
                & F.col('stationName').rlike(PROPS['stationName']['pattern']))
         .withColumn('lineName',F.lit('Victoria'))
         .withWatermark('event_time',f'{WATERMARK_MINUTES} minutes'))
w = F.window('event_time',f'{WINDOW_MINUTES} minutes')
station = (valid.groupBy(w,'stationName').agg(F.count('*').alias('imminent_predictions'))
           .select(F.col('window.start').alias('window_start_utc'),F.col('window.end').alias('window_end_utc'),
                   F.col('stationName').alias('station'),'imminent_predictions'))
line = (valid.groupBy(w,'lineName').agg(F.round(F.avg('timeToStation'),2).alias('avg_imminent_eta_seconds'),
                                       F.count('*').alias('prediction_count'))
        .select(F.col('window.start').alias('window_start_utc'),F.col('window.end').alias('window_end_utc'),
                F.col('lineName').alias('line'),'avg_imminent_eta_seconds','prediction_count'))
print('Powered by TfL Open Data | UTC | ETA averages use imminent predictions only',flush=True)
print('Counts represent prediction observations, not unique trains or passenger counts.',flush=True)
# Each sink has its own checkpoint. Console is a debugging sink, not transactional.
queries=[]
try:
    for name,frame in [('station_counts',station),('line_averages',line)]:
        q=(frame.writeStream.queryName(name).format('console').outputMode('update')
           .option('truncate','false').option('numRows','100')
           .option('checkpointLocation',str(Path(a.checkpoint).resolve()/name))
           .trigger(processingTime='30 seconds').start())
        queries.append(q)
    spark.streams.awaitAnyTermination()
finally:
    for q in queries:
        if q.isActive: q.stop()
    spark.stop()
