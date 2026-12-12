# Apache Kafka (KRaft) & Schema Registry Design

## KRaft Architecture (ZooKeeper-Free)
Kafka `3.8.0` runs in KRaft combined `broker,controller` mode for single-broker local/CI development, eliminating ZooKeeper operational overhead. In production, the controller quorum scales to 3 or 5 dedicated controller nodes with 3+ brokers (`replication.factor=3`, `min.insync.replicas=2`, `acks=all`).

## Topic Topology (`connectors/kafka/topics.yaml`)
| Topic | Partitions | Cleanup Policy | Key Strategy |
| --- | --- | --- | --- |
| `banking.public.customers` | 6 | `compact,delete` | `customer_id` |
| `banking.public.accounts` | 6 | `compact,delete` | `account_id` |
| `banking.public.transactions` | 12 | `delete` | `customer_id` |
| `banking.public.transaction_entries` | 12 | `delete` | `transaction_id` |
| `banking.public.merchants` | 3 | `compact,delete` | `merchant_id` |
| `banking.public.loans` | 3 | `compact,delete` | `loan_id` |
| `banking.transactions.validated` | 12 | `delete` | `customer_id` |
| `banking.transactions.invalid` | 3 | `delete` | `transaction_id` |
| `banking.transactions.dlq` | 3 | `delete` (14d) | `transaction_id` |
| `banking.transactions.aggregated` | 6 | `delete` | `currency` |

## Partition Ordering Guarantees
Kafka guarantees **strict total ordering within a single partition**, not across topics. By keying `banking.public.transactions` on `customer_id` (via `compute_partition_key`), all events for a given customer land on the same partition in exact WAL commit order.

## Avro Serialization & Schema Evolution
- Wire framing uses Confluent's 5-byte magic+schema_id header via `fastavro` ([registry.py](../schemas/registry.py)).
- [transaction_cdc_v2.avsc](../schemas/avro/transaction_cdc_v2.avsc) demonstrates **BACKWARD-compatible** evolution over `v1` by adding optional default-valued `device_fingerprint` (`null`) and `risk_flag_v2` (`"unassessed"`). `check_backward_compatibility()` rejects new fields without defaults.
