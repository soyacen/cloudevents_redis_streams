// Package redis_streams implements the CloudEvents binding protocol over Redis Streams.
//
// Structured events use the content-type and data fields. Binary events store
// context attributes and extensions in ce_-prefixed fields, datacontenttype in
// content-type, and event data in data. Consumers use Redis consumer groups;
// successful processing acknowledges an entry with XACK, while failed handling
// leaves it pending for recovery.
//
// Construct a Protocol and pass it to the CloudEvents client:
//
//	p, err := redis_streams.NewProtocol(
//		&redis.Options{Addr: "127.0.0.1:6379"},
//		"outgoing-events", "incoming-events", "workers", "worker-1",
//	)
//	if err != nil {
//		log.Fatal(err)
//	}
//	client, err := cloudevents.NewClient(p)
package redis_streams
