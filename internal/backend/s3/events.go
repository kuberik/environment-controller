/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package s3

import (
	"context"
	"encoding/json"
	"net/url"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// ObjectRef is an object named by an S3 change event.
type ObjectRef struct {
	Bucket string
	Key    string
}

type s3Record struct {
	EventSource string `json:"eventSource"`
	S3          struct {
		Bucket struct {
			Name string `json:"name"`
		} `json:"bucket"`
		Object struct {
			Key string `json:"key"`
		} `json:"object"`
	} `json:"s3"`
}

type envelope struct {
	// S3 event notification (direct to SQS).
	Records []s3Record `json:"Records"`
	// SNS notification wrapping one of the others.
	Type    string `json:"Type"`
	Message string `json:"Message"`
	// EventBridge event.
	Source string `json:"source"`
	Detail struct {
		Bucket struct {
			Name string `json:"name"`
		} `json:"bucket"`
		Object struct {
			Key string `json:"key"`
		} `json:"object"`
	} `json:"detail"`
}

// ParseEvent extracts the objects named by an SQS message body. It accepts S3
// event notifications sent straight to SQS, the same wrapped in an SNS
// notification, and EventBridge "Object Created" events. Unknown bodies (such
// as s3:TestEvent) yield nothing. Keys are returned decoded; when decoding is
// ambiguous both forms are returned, since a spurious reconcile is harmless.
func ParseEvent(body string) []ObjectRef {
	var e envelope
	if err := json.Unmarshal([]byte(body), &e); err != nil {
		return nil
	}
	if e.Type == "Notification" && e.Message != "" {
		return ParseEvent(e.Message)
	}
	var out []ObjectRef
	for _, r := range e.Records {
		if r.EventSource != "aws:s3" {
			continue
		}
		// S3 notifications URL-encode keys (spaces as '+').
		if k, err := url.QueryUnescape(r.S3.Object.Key); err == nil {
			out = append(out, ObjectRef{Bucket: r.S3.Bucket.Name, Key: k})
		}
	}
	if e.Source == "aws.s3" && e.Detail.Object.Key != "" {
		k := e.Detail.Object.Key
		out = append(out, ObjectRef{Bucket: e.Detail.Bucket.Name, Key: k})
		if u, err := url.QueryUnescape(k); err == nil && u != k {
			out = append(out, ObjectRef{Bucket: e.Detail.Bucket.Name, Key: u})
		}
	}
	return out
}

// QueueAPI is the part of the SQS client the Watcher uses. *sqs.Client implements it.
type QueueAPI interface {
	ReceiveMessage(ctx context.Context, in *sqs.ReceiveMessageInput, optFns ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error)
	DeleteMessageBatch(ctx context.Context, in *sqs.DeleteMessageBatchInput, optFns ...func(*sqs.Options)) (*sqs.DeleteMessageBatchOutput, error)
}

// Watcher long-polls an SQS queue for S3 change events and hands the changed
// objects to Handle. Messages are deleted once handled. It is a
// controller-runtime Runnable that runs on the leader only, so that a standby
// replica never consumes events the leader needs.
type Watcher struct {
	API      QueueAPI
	QueueURL string
	Handle   func(ctx context.Context, objects []ObjectRef)
	// ErrorBackoff is the pause after a failed receive (default 5s).
	ErrorBackoff time.Duration
}

// NeedLeaderElection implements manager.LeaderElectionRunnable.
func (w *Watcher) NeedLeaderElection() bool { return true }

// Start implements manager.Runnable.
func (w *Watcher) Start(ctx context.Context) error {
	logger := log.FromContext(ctx).WithName("s3-events").WithValues("queue", w.QueueURL)
	backoff := w.ErrorBackoff
	if backoff <= 0 {
		backoff = 5 * time.Second
	}
	logger.Info("Watching S3 change events")
	for ctx.Err() == nil {
		if err := w.poll(ctx); err != nil && ctx.Err() == nil {
			logger.Error(err, "Receiving S3 change events failed")
			select {
			case <-ctx.Done():
			case <-time.After(backoff):
			}
		}
	}
	return nil
}

func (w *Watcher) poll(ctx context.Context) error {
	out, err := w.API.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
		QueueUrl:            aws.String(w.QueueURL),
		MaxNumberOfMessages: 10,
		WaitTimeSeconds:     20,
	})
	if err != nil {
		return err
	}
	if len(out.Messages) == 0 {
		return nil
	}
	var objects []ObjectRef
	entries := make([]sqstypes.DeleteMessageBatchRequestEntry, 0, len(out.Messages))
	for _, m := range out.Messages {
		objects = append(objects, ParseEvent(aws.ToString(m.Body))...)
		entries = append(entries, sqstypes.DeleteMessageBatchRequestEntry{Id: m.MessageId, ReceiptHandle: m.ReceiptHandle})
	}
	if len(objects) > 0 {
		w.Handle(ctx, objects)
	}
	_, err = w.API.DeleteMessageBatch(ctx, &sqs.DeleteMessageBatchInput{QueueUrl: aws.String(w.QueueURL), Entries: entries})
	return err
}
