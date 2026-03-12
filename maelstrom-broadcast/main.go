package main

import (
	"encoding/json"
	"log"
	"os"
	"sync"
	"time"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

func main() {
	n := maelstrom.NewNode()
	pending := map[any]map[string]bool{}
	inflight := map[any]map[string]bool{}
	messages := map[any]bool{}
	neighbors := []any{}
	var mu sync.Mutex

	n.Handle("broadcast", func(msg maelstrom.Message) error {
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		message := body["message"]
		mu.Lock()
		if messages[message] {
			mu.Unlock()
			return nil
		}
		messages[message] = true
		pending[message] = map[string]bool{}
		inflight[message] = map[string]bool{}
		for _, neighbour := range neighbors {
			pending[message][neighbour.(string)] = true
		}
		mu.Unlock()

		for neighbor := range pending[message] {
			nb := neighbor
			mu.Lock()
			inflight[message][nb] = true
			mu.Unlock()
			n.RPC(nb, map[string]any{
				"type":    "broadcast",
				"message": message,
			}, func(msg maelstrom.Message) error {
				mu.Lock()
				delete(pending[message], nb)
				delete(inflight[message], nb)
				mu.Unlock()
				return nil
			})
		}
		return n.Reply(msg, map[string]any{"type": "broadcast_ok"})
	})

	n.Handle("read", func(msg maelstrom.Message) error {
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		mu.Lock()
		result := []any{}
		for m := range messages {
			result = append(result, m)
		}
		body["type"] = "read_ok"
		body["messages"] = result
		mu.Unlock()

		return n.Reply(msg, body)
	})

	n.Handle("topology", func(msg maelstrom.Message) error {
		allNodes := n.NodeIDs()

		myIdx := -1
		for i, id := range allNodes {
			if id == n.ID() {
				myIdx = i
				break
			}
		}

		const b = 5
		mu.Lock()
		neighbors = []any{}

		if myIdx > 0 {
			parentIdx := (myIdx - 1) / b
			neighbors = append(neighbors, allNodes[parentIdx])
		}

		for i := 1; i <= b; i++ {
			childIdx := b*myIdx + i
			if childIdx < len(allNodes) {
				neighbors = append(neighbors, allNodes[childIdx])
			}
		}
		mu.Unlock()

		log.Printf("Node %s (idx %d) neighbors: %v", n.ID(), myIdx, neighbors)
		return n.Reply(msg, map[string]any{"type": "topology_ok"})
	})

	go func() {
		for {
			time.Sleep(time.Millisecond * 100)

			mu.Lock()
			toSend := map[any][]string{}
			for message, neighbors := range pending {
				for neighbor := range neighbors {
					// skip if RPC already in flight for this pair
					if inflight[message] != nil && inflight[message][neighbor] {
						continue
					}
					toSend[message] = append(toSend[message], neighbor)
				}
			}
			// mark as in-flight before releasing lock
			for message, neighbors := range toSend {
				if inflight[message] == nil {
					inflight[message] = map[string]bool{}
				}
				for _, nb := range neighbors {
					inflight[message][nb] = true
				}
			}
			mu.Unlock()

			for message, neighbors := range toSend {
				for _, neighbor := range neighbors {
					nb := neighbor
					n.RPC(nb, map[string]any{
						"type":    "broadcast",
						"message": message,
					}, func(msg maelstrom.Message) error {
						mu.Lock()
						delete(pending[message], nb)
						delete(inflight[message], nb)
						mu.Unlock()
						return nil
					})
				}
			}
		}
	}()

	if err := n.Run(); err != nil {
		log.Printf("ERROR: %s", err)
		os.Exit(1)
	}
}
