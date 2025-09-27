# Cepoll Stress Test

This stress test validates the cepoll multithreaded implementation under high load conditions with specific requirements:

## Test Configuration

- **Number of clients**: 200 concurrent clients
- **Number of worker threads**: 16
- **Test duration**: 30 seconds
- **Message rate**: 3000 messages per second per client
- **Expected total messages**: ~18,000,000 messages (200 clients × 3000 msg/sec × 30 sec)

## Test Requirements Validation

The stress test validates the following requirements:

### 1. Message Delivery
- Tracks total messages sent vs processed
- Verifies 100% message delivery rate

### 2. Client-Worker Affinity
- Ensures each client connection is consistently handled by the same worker thread
- Detects and reports any affinity violations where a client gets processed by different workers

### 3. Worker Load Distribution
- Verifies that all 10 worker threads are actively processing messages
- Provides load distribution analysis across workers
- Calculates load balance metrics

## Test Components

### Connection Affinity Tracking
- Each client connection is assigned to a specific worker on first message
- Subsequent messages from the same connection are verified against the assigned worker
- Violations are logged as warnings

### Message Tracking
- Tracks messages sent vs messages processed
- Maintains client-specific message counts
- Maintains worker-specific message counts

### Periodic Reporting
- Provides status updates every 10 seconds during the test
- Reports messages sent/processed at regular intervals

## Build and Run

```bash
mkdir build && cd build
cmake ..
make
./stress_test
```

## Expected Output

The test will produce detailed results including:
- Message delivery statistics
- Client-to-worker assignment mapping
- Worker load distribution analysis
- Final assessment of all requirements

## Key Metrics

1. **Message Delivery Rate**: Should be 100%
2. **Worker Utilization**: All 10 workers should process messages
3. **Affinity Compliance**: No affinity violations should occur
4. **Load Balance**: Reasonable distribution across workers