#!/bin/bash

echo "🚀 Starting Load Test with Multiple Producers"
echo "This simulates distributed production environment"
echo ""

# Start 5 producer instances in background
for i in {1..5}; do
    echo "Starting producer $i..."
    ./venv/bin/python producer/event_producer.py &
    PIDS[$i]=$!
done

echo ""
echo "✓ All producers started"
echo "Press Ctrl+C to stop all producers"
echo ""

# Wait for user interrupt
trap "kill ${PIDS[@]}; exit" INT
wait
