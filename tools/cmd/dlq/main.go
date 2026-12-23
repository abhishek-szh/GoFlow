// Command dlq inspects dead letters and replays them.
//
//	dlq list
//	dlq replay <event-id>...
//	dlq replay --all
//
// A replay publishes the event unchanged to the topic it came from. Services
// that already processed it skip it through their inbox, so a replay reaches
// only the one that failed. Dead letters stay in the topic as a record.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"slices"
	"text/tabwriter"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"goflow/contracts/events"
	"goflow/pkg/messaging"
)

type letter struct {
	record *kgo.Record
	header map[string]string
	event  events.Envelope // zero if the record is not a valid event
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "dlq:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	flags := flag.NewFlagSet("dlq", flag.ContinueOnError)
	broker := flags.String("broker", "localhost:29092", "Kafka address")
	if err := flags.Parse(args); err != nil {
		return err
	}
	args = flags.Args()
	if len(args) == 0 || (args[0] != "list" && args[0] != "replay") || (args[0] == "replay") != (len(args) > 1) {
		return errors.New("usage: dlq [-broker host:port] list | replay <event-id>... | replay --all")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	client, err := messaging.NewProducer([]string{*broker})
	if err != nil {
		return err
	}
	defer client.Close()
	letters, err := read(ctx, client, *broker)
	if err != nil {
		return err
	}
	if args[0] == "list" {
		return list(letters)
	}
	return replay(ctx, client, letters, args[1:])
}

// read returns everything in the dead-letter topic at this moment.
func read(ctx context.Context, client *kgo.Client, broker string) ([]letter, error) {
	ends, err := kadm.NewClient(client).ListEndOffsets(ctx, events.DeadLetterTopic)
	if err == nil {
		err = ends.Error()
	}
	if err != nil {
		return nil, err
	}
	starts, err := kadm.NewClient(client).ListStartOffsets(ctx, events.DeadLetterTopic)
	if err != nil {
		return nil, err
	}
	var want int64
	ends.Each(func(o kadm.ListedOffset) {
		start, _ := starts.Lookup(o.Topic, o.Partition)
		want += o.Offset - start.Offset
	})
	reader, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.ConsumeTopics(events.DeadLetterTopic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	var letters []letter
	for int64(len(letters)) < want {
		fetches := reader.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			return nil, err
		}
		for _, r := range fetches.Records() {
			l := letter{record: r, header: map[string]string{}}
			for _, h := range r.Headers {
				l.header[h.Key] = string(h.Value)
			}
			_ = json.Unmarshal(r.Value, &l.event)
			letters = append(letters, l)
		}
	}
	return letters, nil
}

func list(letters []letter) error {
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, "FAILED AT\tEVENT ID\tTYPE\tAGGREGATE\tGROUP\tATTEMPTS\tERROR")
	for _, l := range letters {
		_, _ = fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n", l.header[messaging.HeaderFailedAt], l.event.EventID, l.event.EventType, l.event.AggregateID,
			l.header[messaging.HeaderGroup], l.header[messaging.HeaderAttempts], l.header[messaging.HeaderError])
	}
	return w.Flush()
}

func replay(ctx context.Context, client *kgo.Client, letters []letter, ids []string) error {
	all := slices.Contains(ids, "--all")
	done := map[string]bool{}
	for _, l := range letters {
		id := l.event.EventID
		if id == "" || done[id] || (!all && !slices.Contains(ids, id)) {
			continue
		}
		topic := l.header[messaging.HeaderTopic]
		if topic == "" {
			return fmt.Errorf("%s: the original topic is unknown", id)
		}
		if err := client.ProduceSync(ctx, &kgo.Record{Topic: topic, Key: l.record.Key, Value: l.record.Value}).FirstErr(); err != nil {
			return fmt.Errorf("%s: %w", id, err)
		}
		done[id] = true
		fmt.Println("replayed", id, l.event.EventType, "to", topic)
	}
	for _, id := range ids {
		if id != "--all" && !done[id] {
			return fmt.Errorf("%s is not in the dead-letter topic", id)
		}
	}
	return nil
}
