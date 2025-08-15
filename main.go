package main

// context – Used to control cancellation, timeouts, or deadlines for operations (like sending messages).
// fmt – Formatting and printing text (Printf, Sprintf, etc.).
// log – Logging messages or errors.
// time – Working with time functions like sleeping between sends.
// github.com/segmentio/kafka-go – The Kafka client library for Go that provides producers, consumers, and topic management.

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

func main() {

	/*
		kafka.NewWriter – Creates a Kafka producer (writer) instance.
		Brokers – A slice of broker addresses; here it’s localhost:9092 (Kafka running locally).
		Topic – The topic in Kafka where messages will be sent (test-topic).
		Balancer – Decides how messages are distributed across partitions.
		&kafka.LeastBytes{} means "send to the partition that currently has the fewest bytes written" — good for balancing load.
	*/

	writer := kafka.NewWriter(kafka.WriterConfig{
		Brokers:  []string{"localhost:9092"},
		Topic:    "test-topic",
		Balancer: &kafka.LeastBytes{},
	})
	// Schedules the writer to close when the function ends, releasing any network connections or resources.
	defer writer.Close()

	for i := 0; i < 1000000; i++ {

		/*
			kafka.Message – Represents a single Kafka message.
			Key – Optional key used for partitioning (same key always goes to the same partition).
			Value – The actual message payload.
			fmt.Sprintf formats strings — here it creates:
			Key: "Key-0", "Key-1", etc.
			Value: "Hello from Go 0", "Hello from Go 1", etc.
			Converted to []byte because Kafka works with raw byte data.
		*/
		msg := kafka.Message{
			Key:   []byte(fmt.Sprintf("Key-%d", i)),
			Value: []byte(fmt.Sprintf("Hello Kafka Go %d", i)),
		}

		/*
			Sends the message to Kafka.
			context.Background() – Base context without timeout or cancellation (can be replaced with one having a deadline).
			If the write fails, it returns an error.
		*/
		err := writer.WriteMessages(context.Background(), msg)

		if err != nil {
			//If there’s any error producing the message, log the error and stop the program immediately.
			log.Fatalf("Failed to write 1 messages :%v", err)
		}

		/*
			Prints the message you just sent so you can see it in your terminal.
			string(msg.Value) converts the byte slice back to a human-readable string.
		*/
		fmt.Println("Produced : ", string(msg.Value))
		/*
			Waits 1 second before sending the next message — avoids flooding Kafka too fast (also makes it easier to observe message flow).
		*/
		time.Sleep(1 * time.Millisecond)
	}

}
