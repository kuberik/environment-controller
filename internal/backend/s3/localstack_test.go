package s3

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/google/go-github/v62/github"
)

// TestRealBucketConcurrentWriters runs two Stores (two clusters) against a real
// S3-compatible endpoint, e.g. LocalStack:
//
//	S3_TEST_ENDPOINT=http://127.0.0.1:4566 S3_TEST_BUCKET=kuberik-environments go test ./internal/backend/s3 -run RealBucket
//
// It checks that the endpoint honours the conditional writes the Store relies
// on: no status is lost while both write to one deployment.
func TestRealBucketConcurrentWriters(t *testing.T) {
	endpoint, bucket := os.Getenv("S3_TEST_ENDPOINT"), os.Getenv("S3_TEST_BUCKET")
	if endpoint == "" || bucket == "" {
		t.Skip("S3_TEST_ENDPOINT and S3_TEST_BUCKET not set")
	}
	ctx := context.Background()
	newStore := func() *Store {
		api := awss3.New(awss3.Options{
			Region:       "us-east-1",
			BaseEndpoint: aws.String(endpoint),
			UsePathStyle: true,
			Credentials:  credentials.NewStaticCredentialsProvider("test", "test", ""),
		})
		return NewStore(api, bucket, "integration-test")
	}
	a, b := newStore(), newStore()
	d, _, err := a.CreateDeployment(ctx, "team", "app", &github.DeploymentRequest{
		Ref: github.String("r"), Task: github.String("deploy:x"), Environment: github.String("x/dev"),
	})
	if err != nil {
		t.Fatal(err)
	}
	const perStore = 10
	var wg sync.WaitGroup
	errs := make(chan error, 2*perStore)
	for _, s := range []*Store{a, b} {
		for i := 0; i < perStore; i++ {
			wg.Add(1)
			go func(s *Store, i int) {
				defer wg.Done()
				_, _, err := s.CreateDeploymentStatus(ctx, "team", "app", d.GetID(), &github.DeploymentStatusRequest{
					State: github.String("in_progress"), Description: github.String(fmt.Sprint(i)),
				})
				if err != nil {
					errs <- err
				}
			}(s, i)
		}
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	st, _, err := newStore().ListDeploymentStatuses(ctx, "team", "app", d.GetID(), &github.ListOptions{PerPage: 100})
	if err != nil {
		t.Fatal(err)
	}
	if len(st) != 2*perStore {
		t.Fatalf("statuses: %d, want %d", len(st), 2*perStore)
	}
}
