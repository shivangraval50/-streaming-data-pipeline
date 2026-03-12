#!/usr/bin/env python3
"""
Async high-throughput producer
Uses aiokafka for maximum performance
"""

import os
import json
import time
import random
import asyncio
from datetime import datetime
from aiokafka import AIOKafkaProducer
from dotenv import load_dotenv
from prometheus_client import Counter, start_http_server

load_dotenv()

events_produced = Counter('events_produced_total', 'Total events produced')

class AsyncFastProducer:
    def __init__(self, bootstrap_servers: str, topic: str):
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.total_events = 0
        
        # Pre-generate templates
        self.event_types = ['user_action', 'system_event', 'transaction', 'sensor_data']
        self.user_ids = [f"u{i}" for i in range(10000)]
    
    def generate_event_fast(self) -> bytes:
        """Generate event and serialize in one step"""
        event = {
            'event_id': f"e{random.randint(1000000, 9999999)}",
            'event_type': random.choice(self.event_types),
            'timestamp': datetime.now().isoformat(),
            'user_id': random.choice(self.user_ids),
            'value': random.random() * 1000,
        }
        return json.dumps(event).encode('utf-8')
    
    async def produce_burst(self, producer, burst_size):
        """Produce a burst of events without waiting"""
        for _ in range(burst_size):
            event_bytes = self.generate_event_fast()
            # Fire and forget - don't await
            asyncio.create_task(producer.send(self.topic, event_bytes))
        
        return burst_size
    
    async def run(self, target_rate=200000, duration=60):
        """Run async producer at maximum speed"""
        print(f"\n🚀 Starting async producer...")
        print(f"Target rate: {target_rate:,} events/second")
        print(f"Duration: {duration} seconds\n")
        
        # Create producer with performance settings
        producer = AIOKafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            compression_type='snappy',
            linger_ms=500,
            max_batch_size=1048576,  # Use max_batch_size instead of batch_size
            request_timeout_ms=30000
        )
        
        await producer.start()
        print("✓ Producer started\n")
        
        start_time = time.time()
        total = 0
        last_report = 0
        
        try:
            while time.time() - start_time < duration:
                # Send large bursts
                burst_size = 10000  # 10K per burst
                
                for _ in range(20):  # 20 concurrent bursts = 200K events
                    event_bytes = self.generate_event_fast()
                    await producer.send(self.topic, event_bytes)
                    total += 1
                
                # Small delay to avoid overwhelming
                await asyncio.sleep(0.01)
                
                # Report every 5 seconds
                elapsed = time.time() - start_time
                if int(elapsed) >= last_report + 5:
                    rate = total / elapsed
                    print(f"  {elapsed:.0f}s: {total:,} events ({rate:,.0f} events/sec)")
                    last_report = int(elapsed)
        
        finally:
            await producer.stop()
        
        total_time = time.time() - start_time
        final_rate = total / total_time
        
        print(f"\n📊 Final Results:")
        print(f"  Total: {total:,} events")
        print(f"  Time: {total_time:.2f}s")
        print(f"  Rate: {final_rate:,.0f} events/sec")
        
        if final_rate >= 200000:
            print(f"  ✅ TARGET ACHIEVED: 200K+ events/sec!")
        elif final_rate >= 100000:
            print(f"  ✅ Excellent: 100K+ events/sec!")
        elif final_rate >= 50000:
            print(f"  ✓ Good: 50K+ events/sec")
        
        return final_rate

def main():
    start_http_server(9090)
    
    producer = AsyncFastProducer(
        bootstrap_servers='localhost:9092',
        topic='events'
    )
    
    asyncio.run(producer.run(target_rate=200000, duration=60))

if __name__ == "__main__":
    main()
