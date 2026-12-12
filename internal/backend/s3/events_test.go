package s3

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

const key = "environments/team/app/deploy:kuberik%2Fapp/kuberik%2Fapp%2Fprod/00000000000000000001.json"

func TestParseEvent(t *testing.T) {
	// S3 notifications URL-encode the key.
	direct := `{"Records":[{"eventSource":"aws:s3","s3":{"bucket":{"name":"b"},"object":{"key":"environments/team/app/deploy%3Akuberik%252Fapp/kuberik%252Fapp%252Fprod/00000000000000000001.json"}}}]}`
	got := ParseEvent(direct)
	if len(got) != 1 || got[0].Key != key || got[0].Bucket != "b" {
		t.Fatalf("direct: %+v", got)
	}
	msg, _ := json.Marshal(direct)
	sns := `{"Type":"Notification","Message":` + string(msg) + `}`
	if got := ParseEvent(sns); len(got) != 1 || got[0].Key != key {
		t.Fatalf("sns: %+v", got)
	}
	eb := `{"source":"aws.s3","detail-type":"Object Created","detail":{"bucket":{"name":"b"},"object":{"key":"` + key + `"}}}`
	found := false
	for _, o := range ParseEvent(eb) {
		found = found || o.Key == key
	}
	if !found {
		t.Fatalf("eventbridge: %+v", ParseEvent(eb))
	}
	if got := ParseEvent(`{"Service":"Amazon S3","Event":"s3:TestEvent"}`); len(got) != 0 {
		t.Fatalf("test event: %+v", got)
	}
	if got := ParseEvent(`not json`); len(got) != 0 {
		t.Fatalf("garbage: %+v", got)
	}
}

type fakeQueue struct {
	msgs    []sqstypes.Message
	deleted int
	cancel  context.CancelFunc
}

func (q *fakeQueue) ReceiveMessage(ctx context.Context, _ *sqs.ReceiveMessageInput, _ ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error) {
	if len(q.msgs) == 0 {
		q.cancel()
		<-ctx.Done()
		return nil, ctx.Err()
	}
	out := &sqs.ReceiveMessageOutput{Messages: q.msgs}
	q.msgs = nil
	return out, nil
}

func (q *fakeQueue) DeleteMessageBatch(_ context.Context, in *sqs.DeleteMessageBatchInput, _ ...func(*sqs.Options)) (*sqs.DeleteMessageBatchOutput, error) {
	q.deleted += len(in.Entries)
	return &sqs.DeleteMessageBatchOutput{}, nil
}

func TestWatcherHandlesAndDeletes(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	body := `{"source":"aws.s3","detail":{"bucket":{"name":"b"},"object":{"key":"` + key + `"}}}`
	q := &fakeQueue{cancel: cancel, msgs: []sqstypes.Message{
		{MessageId: aws.String("1"), ReceiptHandle: aws.String("r1"), Body: aws.String(body)},
		{MessageId: aws.String("2"), ReceiptHandle: aws.String("r2"), Body: aws.String(`{}`)},
	}}
	var handled []ObjectRef
	w := &Watcher{API: q, QueueURL: "q", Handle: func(_ context.Context, o []ObjectRef) { handled = append(handled, o...) }}
	if err := w.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if len(handled) == 0 || handled[0].Key != key {
		t.Fatalf("handled %+v", handled)
	}
	if q.deleted != 2 {
		t.Fatalf("deleted %d", q.deleted)
	}
	if !w.NeedLeaderElection() {
		t.Fatal("watcher must run on the leader only")
	}
}
