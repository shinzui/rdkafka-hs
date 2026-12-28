---
okf_version: "0.2"
---

# Files

- [profile.dhall](profile.dhall)

# Improvement Request

- [Expose librdkafka's queue event notification for consumers](1-expose-queue-event-notification-for-consumers.md) - Bind rd_kafka_queue_io_event_enable and apply it to the queue the consumer reads from, so an application can wait for records without blocking in a poll or polling on a timer.
- [Support a bounded, assign-only observer consumer](2-support-a-bounded-assign-only-observer-consumer.md) - Let a consumer be built without subscribing, report which partition a partition-EOF or per-message error belongs to, and destroy the client deterministically, so a read-only observer can scan partitions to their end without joining a group or leaking a client.
- [Preserve wire order when decoding record headers](3-preserve-wire-order-when-decoding-record-headers.md) - Return consumed Kafka headers in their original wire order so duplicate header names retain last-value semantics for event type and business-key correlation.
- [Send the offsets of several partitions to a transaction in one call](4-send-the-offsets-of-several-partitions-to-a-transaction-in-one-call.md) - Add a transaction function that takes the offsets of several partitions and passes them to librdkafka in one call, so a consume-transform-produce transaction over more than one input partition works on a broker that accepts one offsets call in a transaction.
- [Make destroying a consumer safe while another thread polls it](5-make-destroying-a-consumer-safe-while-another-thread-polls-it.md) - Have destroyConsumer end or wait for polls the application has in progress before it frees the native client, so a service that is told to stop while one of its threads polls can destroy its consumer without first serializing the two itself.
- [Poll for records without allocating a buffer for a fatal error's text](6-poll-for-records-without-allocating-a-buffer-for-a-fatal-error-s-text.md) - Have the consumer's polls ask librdkafka for a raised fatal error without the 8 KiB text buffer they allocate on every call, which makes a consumer that reads one record a call allocate two and a half to three times what hw-kafka-client does and read a fifth to a quarter fewer records a second.
- [Reduce the processor cost of single-record consumer polls](7-reduce-the-processor-cost-of-single-record-consumer-polls.md) - Close the throughput and processor time gaps that remain on the controlled single-record drain after the fatal error buffer was removed in 1.1.0.1.
