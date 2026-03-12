#!/usr/bin/env python3
"""
ClickHouse consumer for analytics
Writes processed events to ClickHouse for fast queries
"""

import os
import json
import asyncio
from datetime import datetime
from typing import List, Dict
import time

from aiokafka import AIOKafkaConsumer
from clickhouse_driver import Client as ClickHouseClient
from dotenv import load_dotenv
from prometheus_client import Counter, Histogram, start_http_server

load_dotenv()

# Metrics
events_written = Counter('events_written_total', 'Total events written to ClickHouse')
write_latency = Histogram('write_latency_seconds', 'ClickHouse write latency')

class ClickHouseConsumer:
    def __init__(
        self,
        bootstrap_servers: str,
        topic: str,
        clickhouse_host: str,
        clickhouse_db: str,
        batch_size: int = 1000
    ):
        """
        Consumer that writes to ClickHouse
        """
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.batch_size = batch_size
        
        # ClickHouse client
        self.ch_client = ClickHouseClient(
            host=clickhouse_host,
            database=clickhouse_db
        )
        
        # Stats
        self.total_written = 0
        self.start_time = None
        
        print(f"✓ ClickHouse Consumer initialized")
        print(f"  Topic: {topic}")
        print(f"  ClickHouse: {clickhouse_host}/{clickhouse_db}")
        print(f"  Batch size: {batch_size}")
    
    def setup_schema(self):
        """Create ClickHouse tables"""
        # Create database
        self.ch_client.execute(f"CREATE DATABASE IF NOT EXISTS {os.getenv('CLICKHOUSE_DATABASE', 'streaming_db')}")
        
        # Create events table
        self.ch_client.execute('''
            CREATE TABLE IF NOT EXISTS events (
                event_id String,
                event_type String,
                timestamp DateTime,
                user_id String,
                value Float64,
                hour_of_day UInt8,
                day_of_week UInt8,
                is_anomaly UInt8,
                anomaly_score Float64,
                processing_latency_ms Float64,
                processed_at DateTime
            ) ENGINE = MergeTree()
            ORDER BY (timestamp, event_id)
            PARTITION BY toYYYYMM(timestamp)
        ''')
        
        print("✓ ClickHouse schema initialized")
    
    def write_batch(self, events: List[Dict]):
        """Write batch to ClickHouse"""
        if not events:
            return
        
        start_time = time.time()
        
        try:
            # Prepare data
            data = []
            for event in events:
                try:
                    data.append((
                        event.get('event_id', ''),
                        event.get('event_type', ''),
                        datetime.fromisoformat(event.get('timestamp', '').replace('Z', '+00:00')),
                        event.get('user_id', ''),
                        event.get('value', 0),
                        event.get('hour_of_day', 0),
                        event.get('day_of_week', 0),
                        1 if event.get('is_anomaly', False) else 0,
                        event.get('anomaly_score', 0),
                        event.get('processing_latency_ms', 0),
                        datetime.fromisoformat(event.get('processed_at', '').replace('Z', '+00:00'))
                    ))
                except Exception as e:
                    print(f"Error preparing event: {e}")
            
            # Write to ClickHouse
            if data:
                self.ch_client.execute(
                    'INSERT INTO events VALUES',
                    data
                )
                
                self.total_written += len(data)
                events_written.inc(len(data))
                
                latency = time.time() - start_time
                write_latency.observe(latency)
                
        except Exception as e:
            print(f"Error writing to ClickHouse: {e}")
    
    async def consume_and_write(self):
        """Consume from Kafka and write to ClickHouse"""
        print("\n🚀 Starting ClickHouse consumer...")
        
        self.start_time = time.time()
        
        # Create Kafka consumer
        consumer = AIOKafkaConsumer(
            self.topic,
            bootstrap_servers=self.bootstrap_servers,
            group_id='clickhouse-consumer',
            auto_offset_reset='latest',
            enable_auto_commit=True,
            max_poll_records=self.batch_size
        )
        
        await consumer.start()
        print("✓ Kafka connection established")
        print("✓ Consuming events...\n")
        
        try:
            batch = []
            last_write = time.time()
            
            async for msg in consumer:
                try:
                    event = json.loads(msg.value.decode('utf-8'))
                    batch.append(event)
                    
                    # Write batch
                    if len(batch) >= self.batch_size or (time.time() - last_write) > 1.0:
                        self.write_batch(batch)
                        
                        # Stats
                        elapsed = time.time() - self.start_time
                        if int(elapsed) % 5 == 0:
                            throughput = self.total_written / elapsed
                            print(f"  {elapsed:.0f}s: {self.total_written:,} events written "
                                  f"({throughput:,.0f} events/sec)")
                        
                        batch = []
                        last_write = time.time()
                        
                except Exception as e:
                    print(f"Error processing message: {e}")
                    
        except KeyboardInterrupt:
            print("\n\n⏹ Stopping consumer...")
            
            # Write remaining batch
            if batch:
                self.write_batch(batch)
                
        finally:
            await consumer.stop()
            
            # Final stats
            total_time = time.time() - self.start_time
            avg_throughput = self.total_written / total_time
            
            print(f"\n📊 Final Statistics:")
            print(f"  Total written: {self.total_written:,}")
            print(f"  Total time: {total_time:.2f}s")
            print(f"  Average throughput: {avg_throughput:,.0f} events/sec")

def main():
    # Start metrics server
    start_http_server(int(os.getenv('METRICS_PORT_CONSUMER', 9092)))
    
    consumer = ClickHouseConsumer(
        bootstrap_servers=os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092'),
        topic=os.getenv('KAFKA_TOPIC_PROCESSED', 'processed_events'),
        clickhouse_host=os.getenv('CLICKHOUSE_HOST', 'localhost'),
        clickhouse_db=os.getenv('CLICKHOUSE_DATABASE', 'streaming_db'),
        batch_size=1000
    )
    
    # Setup schema
    consumer.setup_schema()
    
    # Run async
    asyncio.run(consumer.consume_and_write())

if __name__ == "__main__":
    main()
