package canal

import (
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/withlin/canal-go/client"
)

func TestCanalFailoverCursor(t *testing.T) {
	address := os.Getenv("ZG_CANAL_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires an isolated Canal server")
	}
	port, err := strconv.Atoi(os.Getenv("ZG_CANAL_TEST_PORT"))
	if err != nil {
		t.Fatal(err)
	}
	seen := make(map[string]bool)
	for _, id := range strings.Split(os.Getenv("ZG_CANAL_TEST_IDS"), ",") {
		seen[id] = false
	}
	conn := client.NewSimpleCanalConnector(address, port, "canal", "canal", "example", 4000, 60000)
	if err := conn.Connect(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if closeErr := conn.DisConnection(); closeErr != nil {
			t.Error(closeErr)
		}
	}()
	if err := conn.Subscribe(`zhiguang\.outbox`); err != nil {
		t.Fatal(err)
	}
	if _, ok := seen[""]; ok {
		return
	}
	deadline := time.Now().Add(40 * time.Second)
	for time.Now().Before(deadline) {
		msg, err := conn.GetWithOutAck(100, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		if msg.Id < 0 {
			time.Sleep(200 * time.Millisecond)
			continue
		}
		payloads, err := parseEntries(entryPtrSlice(msg.Entries))
		if err != nil {
			t.Fatal(err)
		}
		for id := range seen {
			for _, payload := range payloads {
				if strings.Contains(string(payload), `"id":"`+id+`"`) {
					seen[id] = true
				}
			}
		}
		if err := conn.Ack(msg.Id); err != nil {
			t.Fatal(err)
		}
		all := true
		for _, found := range seen {
			all = all && found
		}
		if all {
			return
		}
	}
	t.Fatalf("missing Canal events: %v", seen)
}
