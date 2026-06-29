// Command client is a small CLI for exercising the broker by hand:
//
//	client -mode sub -topic orders          # subscribe and print messages
//	client -mode pub -topic orders          # read stdin lines and publish them
package main

import (
	"bufio"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"

	"github.com/yourusername/mini-mq/pkg/client"
)

func main() {
	addr := flag.String("addr", "localhost:9000", "broker address")
	mode := flag.String("mode", "", "sub or pub")
	topic := flag.String("topic", "", "topic name")
	flag.Parse()

	if *mode == "" || *topic == "" {
		log.Fatal("usage: client -mode <sub|pub> -topic <name> [-addr host:port]")
	}

	c, err := client.Dial(*addr)
	if err != nil {
		log.Fatalf("dial: %v", err)
	}
	defer c.Close()

	switch *mode {
	case "sub":
		runSub(c, *topic)
	case "pub":
		runPub(c, *topic)
	default:
		log.Fatalf("unknown mode %q (want sub or pub)", *mode)
	}
}

func runSub(c *client.Client, topic string) {
	if err := c.Subscribe(topic); err != nil {
		log.Fatalf("subscribe: %v", err)
	}
	fmt.Printf("subscribed to %q — waiting for messages (Ctrl+C to quit)\n", topic)
	for {
		msg, err := c.Receive()
		if err != nil {
			log.Fatalf("receive: %v", err)
		}
		fmt.Printf("[%s] %s\n", msg.Topic, msg.Payload)
	}
}

func runPub(c *client.Client, topic string) {
	fmt.Printf("publishing to %q — type a message per line (Ctrl+D to quit)\n", topic)
	sc := bufio.NewScanner(os.Stdin)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		if err := c.Publish(topic, []byte(line)); err != nil {
			log.Fatalf("publish: %v", err)
		}
	}
	if err := sc.Err(); err != nil {
		log.Fatalf("stdin: %v", err)
	}
}
