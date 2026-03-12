#!/bin/bash

echo "=========================================="
echo "Setting up Streaming Pipeline Infrastructure"
echo "=========================================="

# Colors
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m' # No Color

# Check if Homebrew is installed
if ! command -v brew &> /dev/null; then
    echo -e "${RED}✗ Homebrew not found. Please install Homebrew first.${NC}"
    exit 1
fi

echo -e "\n${YELLOW}[1/5] Installing Java (required for Kafka)${NC}"
if command -v java &> /dev/null; then
    echo -e "${GREEN}✓ Java already installed${NC}"
else
    brew install openjdk@11
    echo 'export PATH="/opt/homebrew/opt/openjdk@11/bin:$PATH"' >> ~/.zshrc
    source ~/.zshrc
    echo -e "${GREEN}✓ Java installed${NC}"
fi

echo -e "\n${YELLOW}[2/5] Installing Kafka${NC}"
if command -v kafka-server-start &> /dev/null; then
    echo -e "${GREEN}✓ Kafka already installed${NC}"
else
    brew install kafka
    echo -e "${GREEN}✓ Kafka installed${NC}"
fi

echo -e "\n${YELLOW}[3/5] Installing ClickHouse${NC}"
if command -v clickhouse &> /dev/null; then
    echo -e "${GREEN}✓ ClickHouse already installed${NC}"
else
    brew install clickhouse
    echo -e "${GREEN}✓ ClickHouse installed${NC}"
fi

echo -e "\n${YELLOW}[4/5] Starting Services${NC}"

# Start Zookeeper
echo "Starting Zookeeper..."
brew services start zookeeper
sleep 2
echo -e "${GREEN}✓ Zookeeper started${NC}"

# Start Kafka
echo "Starting Kafka..."
brew services start kafka
sleep 3
echo -e "${GREEN}✓ Kafka started${NC}"

# Start ClickHouse
echo "Starting ClickHouse..."
brew services start clickhouse
sleep 2
echo -e "${GREEN}✓ ClickHouse started${NC}"

echo -e "\n${YELLOW}[5/5] Creating Kafka Topics${NC}"

# Wait for Kafka to be ready
sleep 5

# Create topics
kafka-topics --create --topic events --bootstrap-server localhost:9092 --partitions 4 --replication-factor 1 --if-not-exists
kafka-topics --create --topic processed_events --bootstrap-server localhost:9092 --partitions 4 --replication-factor 1 --if-not-exists
kafka-topics --create --topic anomalies --bootstrap-server localhost:9092 --partitions 2 --replication-factor 1 --if-not-exists

echo -e "${GREEN}✓ Kafka topics created${NC}"

echo -e "\n${YELLOW}[6/6] Verifying Services${NC}"

# Verify Kafka
if kafka-topics --list --bootstrap-server localhost:9092 &> /dev/null; then
    echo -e "${GREEN}✓ Kafka is running${NC}"
else
    echo -e "${RED}✗ Kafka is not responding${NC}"
fi

# Verify ClickHouse
if clickhouse-client --query "SELECT 1" &> /dev/null; then
    echo -e "${GREEN}✓ ClickHouse is running${NC}"
else
    echo -e "${RED}✗ ClickHouse is not responding${NC}"
fi

echo -e "\n=========================================="
echo -e "${GREEN}✓ Infrastructure setup complete!${NC}"
echo "=========================================="
echo ""
echo "Available Kafka topics:"
kafka-topics --list --bootstrap-server localhost:9092
echo ""
echo "Next steps:"
echo "  1. Run the producer:  ./venv/bin/python producer/event_producer.py"
echo "  2. Run the processor: ./venv/bin/python processor/stream_processor.py"
echo "  3. Run the consumer:  ./venv/bin/python consumer/clickhouse_consumer.py"
echo "  4. Run tests:         ./venv/bin/python test_pipeline.py"
echo ""
