from kafka import KafkaConsumer
import redis
import pysolr
from cassandra.cluster import Cluster
import json
from datetime import datetime

# Kafka consumer
consumer = KafkaConsumer(
    'bart-daily-exits',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='earliest',
    group_id='daily-exits-pipeline',
    value_deserializer=lambda v: json.loads(v.decode('utf-8'))
)

# Redis client
redis_client = redis.Redis(host='localhost', port=6379, db=0)

# Solr client
solr_client = pysolr.Solr('http://localhost:8983/solr/bart', timeout=10)

# Cassandra client
cluster = Cluster(['127.0.0.1'], port=9042)
session = cluster.connect()
session.execute("""
CREATE KEYSPACE IF NOT EXISTS bart
WITH REPLICATION = {'class': 'SimpleStrategy', 'replication_factor': 1}
""")
session.set_keyspace('bart')
session.execute("""
CREATE TABLE IF NOT EXISTS daily_exits (
    fiscal_year text,
    quarter text,
    month text,
    day_type text,
    date text PRIMARY KEY,
    total int,
    station_exits map<text,int>,
    data_as_of timestamp,
    data_loaded_at timestamp
)
""")

# Consume messages from Kafka
for message in consumer:
    record = message.value


    redis_key = f"{record['fiscal_year']}:{record['date']}"
    redis_client.set(redis_key, json.dumps(record))

    # solr to support wide range of searches
    solr_client.add([record])

    # Save to Cassandra (main database)
    data_as_of = datetime.fromisoformat(record['data_as_of']) if record['data_as_of'] else None
    data_loaded_at = datetime.fromisoformat(record['data_loaded_at']) if record['data_loaded_at'] else None

    session.execute("""
        INSERT INTO daily_exits (fiscal_year, quarter, month, day_type, date, total, station_exits, data_as_of, data_loaded_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
    """, (
        record['fiscal_year'],
        record['quarter'],
        record['month'],
        record['day_type'],
        record['date'],
        record['total'],
        record['station_exits'],
        data_as_of,
        data_loaded_at
    ))

    print(f"Processed record {record['date']} into Redis, Solr, and Cassandra")
