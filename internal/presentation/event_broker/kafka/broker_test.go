package kafka

import (
	"context"
	"testing"
	"time"

	segmentkafka "github.com/segmentio/kafka-go"
)

func TestEventKeyUsesRegistrationAggregate(t *testing.T) {
	first := []byte(`{"session_id":"session-1","event":"user-created"}`)
	second := []byte(`{"session_id":"session-1","event":"auth-created"}`)

	if got, want := string(eventKey(first)), "session-1"; got != want {
		t.Fatalf("eventKey(first) = %q, want aggregate key %q", got, want)
	}
	if got, want := string(eventKey(second)), "session-1"; got != want {
		t.Fatalf("eventKey(second) = %q, want aggregate key %q", got, want)
	}
}

func TestConsumeInOrderDoesNotCommitPastAnUnfinishedHandler(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reader := &orderedTestReader{
		messages: []segmentkafka.Message{{Offset: 10}, {Offset: 11}},
		cancel:   cancel,
	}
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	secondStarted := make(chan struct{})

	done := make(chan error, 1)
	go func() {
		done <- consumeInOrder(ctx, reader, func(_ context.Context, message segmentkafka.Message) error {
			switch message.Offset {
			case 10:
				close(firstStarted)
				<-releaseFirst
			case 11:
				close(secondStarted)
			}
			return nil
		})
	}()

	select {
	case <-firstStarted:
	case <-time.After(time.Second):
		t.Fatal("first handler did not start")
	}
	if reader.fetches != 1 || len(reader.committed) != 0 {
		t.Fatalf("while first handler is blocked: fetched=%d committed=%v", reader.fetches, reader.committed)
	}
	close(releaseFirst)
	select {
	case <-secondStarted:
	case <-time.After(time.Second):
		t.Fatal("second handler did not start after first completed")
	}
	select {
	case err := <-done:
		if err != context.Canceled {
			t.Fatalf("consumeInOrder error = %v, want context.Canceled after test records", err)
		}
	case <-time.After(time.Second):
		t.Fatal("consumer did not stop after the test records were committed")
	}
	if got, want := reader.committed, []int64{10, 11}; !equalOffsets(got, want) {
		t.Fatalf("committed offsets = %v, want %v", got, want)
	}
}

type orderedTestReader struct {
	messages  []segmentkafka.Message
	fetches   int
	committed []int64
	cancel    context.CancelFunc
}

func (r *orderedTestReader) FetchMessage(ctx context.Context) (segmentkafka.Message, error) {
	if r.fetches < len(r.messages) {
		message := r.messages[r.fetches]
		r.fetches++
		return message, nil
	}
	<-ctx.Done()
	return segmentkafka.Message{}, ctx.Err()
}

func (r *orderedTestReader) CommitMessages(_ context.Context, messages ...segmentkafka.Message) error {
	for _, message := range messages {
		r.committed = append(r.committed, message.Offset)
	}
	if len(r.committed) == len(r.messages) {
		r.cancel()
	}
	return nil
}

func (r *orderedTestReader) Close() error { return nil }

func equalOffsets(left, right []int64) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}
