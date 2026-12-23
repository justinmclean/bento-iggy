# Apache Iggy input and output for Bento

This plugin lets [Bento](https://warpstreamlabs.github.io/bento/) pipelines read from and write to [Apache Iggy](https://iggy.apache.org) topics.

It is in development. It is built on the Iggy Go SDK 0.10.0 and Bento 1.23.0, and tested against Iggy server 0.10.0.

## Try it

```bash
make up
go run ./cmd/bento-iggy -c example/send.yaml
go run ./cmd/bento-iggy -c example/receive.yaml
```

The second pipeline prints the orders until you stop it with Ctrl+C.

## Use

`make binary` builds Bento with this plugin and Bento's `io`, `kafka` and `pure` components. To use other components, add their import to [cmd/bento-iggy/main.go](cmd/bento-iggy/main.go), or import `github.com/justinmclean/bento-iggy/iggy` in your own Bento build.

```yaml
input:
  iggy:
    address: localhost:8090
    username: ${IGGY_USERNAME}
    password: ${IGGY_PASSWORD}
    stream: shop
    topic: orders
    consumer_group: billing

output:
  iggy:
    address: localhost:8090
    username: ${IGGY_USERNAME}
    password: ${IGGY_PASSWORD}
    stream: shop
    topic: invoices
    partition_key: ${! json("customer") }
    max_in_flight: 1
    batching:
      count: 100
      period: 100ms
```

These commands print every setting with its description:

```bash
go run ./cmd/bento-iggy list --format json-full
go run ./cmd/bento-iggy create iggy//iggy
```

## Delivery

- Delivery is at least once. The input stores its position once a second and at shutdown, and never past a message that is still in the pipeline.
- A new consumer group starts at the first message of the topic.
- Messages with the same `partition_key` go to the same partition. Set the output's `max_in_flight` to 1 to keep their order. A pipeline that reads them keeps the order with `threads: 1`.
- A send whose reply was lost can write the messages twice when it is retried.

## Limits

- Iggy does not accept empty messages, so sending one fails.
- Iggy limits a header value to 255 bytes. A message with longer metadata fails when that metadata is selected for sending.
- The input hands messages to the pipeline one at a time. Use a `batching` policy on the output to group them.

## Tests

```bash
make test
make up
make test_integration
make test_restart
```
