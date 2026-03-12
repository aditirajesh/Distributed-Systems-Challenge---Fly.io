package main

import (
	"encoding/json"
	"log"
	"os"
	"fmt"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

func main() {
	n := maelstrom.NewNode()
	counter := 0

	n.Handle("generate", func(msg maelstrom.Message) error {
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		node_id := n.ID()


		body["type"] = "generate_ok"
		body["id"] = fmt.Sprintf("%s-%d", node_id, counter)
		counter += 1 

		return n.Reply(msg,body)

	})

	if err := n.Run(); err != nil {
		log.Printf("ERROR: %s", err)
		os.Exit(1)
	}
}
	