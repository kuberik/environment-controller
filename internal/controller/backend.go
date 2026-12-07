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

package controller

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials/stscreds"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/google/go-github/v62/github"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	k8sptr "k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log"

	kuberikv1alpha1 "github.com/kuberik/environment-controller/api/v1alpha1"
	s3store "github.com/kuberik/environment-controller/internal/backend/s3"
)

// deploymentsAPI is the deployment store the reconciler reads and writes. It is
// the subset of GitHub's Deployments API the controller uses: the GitHub
// backend is *github.RepositoriesService, the S3 backend is *s3.Store.
type deploymentsAPI interface {
	ListDeployments(ctx context.Context, owner, repo string, opts *github.DeploymentsListOptions) ([]*github.Deployment, *github.Response, error)
	GetDeployment(ctx context.Context, owner, repo string, id int64) (*github.Deployment, *github.Response, error)
	CreateDeployment(ctx context.Context, owner, repo string, req *github.DeploymentRequest) (*github.Deployment, *github.Response, error)
	ListDeploymentStatuses(ctx context.Context, owner, repo string, id int64, opts *github.ListOptions) ([]*github.DeploymentStatus, *github.Response, error)
	CreateDeploymentStatus(ctx context.Context, owner, repo string, id int64, req *github.DeploymentStatusRequest) (*github.DeploymentStatus, *github.Response, error)
}

var (
	_ deploymentsAPI = (*github.RepositoriesService)(nil)
	_ deploymentsAPI = (*s3store.Store)(nil)
)

const (
	// backendTypeS3 keeps deployments in an S3 bucket shared by all clusters.
	backendTypeS3 = "s3"
	// RoleARNAnnotation names the IAM role a ServiceAccount maps to (the IRSA annotation).
	RoleARNAnnotation = "eks.amazonaws.com/role-arn"
	// s3TokenAudience is the audience of ServiceAccount tokens exchanged with STS.
	s3TokenAudience = "sts.amazonaws.com"
	// defaultS3Prefix is the key prefix when spec.backend.s3.prefix is empty.
	defaultS3Prefix = "environments"
	// s3TokenExpiration is the lifetime of requested ServiceAccount tokens.
	s3TokenExpiration = time.Hour
	// tokenRequestTimeout bounds one TokenRequest call.
	tokenRequestTimeout = 30 * time.Second
)

// supportedBackend reports whether the controller handles a backend type.
func supportedBackend(t string) bool {
	return t == backendTypeGitHub || t == backendTypeS3
}

// S3Backend is the runtime of the "s3" Environment backend. Everything about
// the bucket (name, region, prefix, credentials, events queue) comes from each
// Environment's spec.backend.s3; this only caches clients and runs the event
// watchers. It is a leader-only manager Runnable: queue watchers run while it
// is started.
type S3Backend struct {
	// LoadAWSConfig returns the base AWS configuration for a region (tests
	// inject one). Nil means config.LoadDefaultConfig with that region.
	LoadAWSConfig func(ctx context.Context, region string) (aws.Config, error)
	// NewObjectAPI builds the S3 client for a configuration (tests inject a
	// fake). Nil means s3.NewFromConfig.
	NewObjectAPI func(aws.Config) s3store.ObjectAPI
	// NewQueueAPI builds the SQS client for a configuration. Nil means sqs.NewFromConfig.
	NewQueueAPI func(aws.Config) s3store.QueueAPI

	mu       sync.Mutex
	stores   map[string]*s3store.Store
	configs  map[string]aws.Config // credentials per namespace/ServiceAccount/role/region
	watchers map[string]bool       // queue URL -> watcher running
	ctx      context.Context       // set while started
	handle   func(context.Context, []s3store.ObjectRef)
}

// NeedLeaderElection implements manager.LeaderElectionRunnable: queue messages
// are consumed by the leader only.
func (b *S3Backend) NeedLeaderElection() bool { return true }

// Start implements manager.Runnable.
func (b *S3Backend) Start(ctx context.Context) error {
	b.mu.Lock()
	b.ctx = ctx
	b.mu.Unlock()
	<-ctx.Done()
	b.mu.Lock()
	b.ctx = nil
	b.watchers = nil
	b.mu.Unlock()
	return nil
}

func (b *S3Backend) awsConfig(ctx context.Context, region string) (aws.Config, error) {
	if b.LoadAWSConfig != nil {
		return b.LoadAWSConfig(ctx, region)
	}
	return awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(region))
}

func (b *S3Backend) store(key string, cfg aws.Config, bucket, prefix string) *s3store.Store {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.stores == nil {
		b.stores = map[string]*s3store.Store{}
	}
	if s, ok := b.stores[key]; ok {
		return s
	}
	var api s3store.ObjectAPI
	if b.NewObjectAPI != nil {
		api = b.NewObjectAPI(cfg)
	} else {
		api = awss3.NewFromConfig(cfg)
	}
	s := s3store.NewStore(api, bucket, prefix)
	b.stores[key] = s
	return s
}

var queueRegion = regexp.MustCompile(`^https://sqs[.-]([a-z0-9-]+)\.amazonaws\.com/`)

// ensureWatcher starts one watcher per queue URL while the backend is started,
// with the credentials of the first Environment that names the queue.
func (b *S3Backend) ensureWatcher(queueURL string, cfg aws.Config) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.ctx == nil || b.handle == nil || b.watchers[queueURL] {
		return
	}
	if b.watchers == nil {
		b.watchers = map[string]bool{}
	}
	b.watchers[queueURL] = true
	cfg = cfg.Copy()
	if m := queueRegion.FindStringSubmatch(queueURL); m != nil {
		cfg.Region = m[1]
	}
	var api s3store.QueueAPI
	if b.NewQueueAPI != nil {
		api = b.NewQueueAPI(cfg)
	} else {
		api = sqs.NewFromConfig(cfg)
	}
	w := &s3store.Watcher{API: api, QueueURL: queueURL, Handle: b.handle}
	go func(ctx context.Context) { _ = w.Start(ctx) }(b.ctx)
}

// getBackend returns the deployment store of an Environment's backend.
func (r *GitHubEnvironmentReconciler) getBackend(ctx context.Context, env *kuberikv1alpha1.Environment) (deploymentsAPI, error) {
	switch env.Spec.Backend.Type {
	case backendTypeGitHub:
		gh, err := r.getGitHubClient(ctx, env)
		if err != nil {
			return nil, err
		}
		return gh.Repositories, nil
	case backendTypeS3:
		return r.getS3Store(ctx, env)
	default:
		return nil, fmt.Errorf("unsupported backend: %s", env.Spec.Backend.Type)
	}
}

// s3Prefix is the effective key prefix of an s3 backend config.
func s3Prefix(c *kuberikv1alpha1.S3BackendConfig) string {
	if c.Prefix == "" {
		return defaultS3Prefix
	}
	return c.Prefix
}

// getS3Store returns the S3 store for an Environment, with the credentials of
// spec.backend.s3.serviceAccountName: the controller requests a token for that
// ServiceAccount (audience sts.amazonaws.com) and exchanges it for the IAM role
// in its eks.amazonaws.com/role-arn annotation, so each namespace reaches only
// what its own role allows. It also starts the watcher of the events queue.
func (r *GitHubEnvironmentReconciler) getS3Store(ctx context.Context, env *kuberikv1alpha1.Environment) (deploymentsAPI, error) {
	c := env.Spec.Backend.S3
	if c == nil || c.Bucket == "" || c.Region == "" || c.ServiceAccountName == "" {
		return nil, errors.New("the s3 backend needs spec.backend.s3 with bucket, region and serviceAccountName")
	}
	b := r.s3Backend()
	sa := &corev1.ServiceAccount{}
	reader := r.APIReader
	if reader == nil {
		reader = r.Client
	}
	if err := reader.Get(ctx, types.NamespacedName{Namespace: env.Namespace, Name: c.ServiceAccountName}, sa); err != nil {
		return nil, fmt.Errorf("failed to get ServiceAccount %s: %w", c.ServiceAccountName, err)
	}
	roleARN := sa.Annotations[RoleARNAnnotation]
	if roleARN == "" {
		return nil, fmt.Errorf("ServiceAccount %s has no %s annotation", c.ServiceAccountName, RoleARNAnnotation)
	}
	key := strings.Join([]string{env.Namespace, c.ServiceAccountName, roleARN, c.Region}, "|")
	cfg, err := b.roleConfig(ctx, key, c.Region, roleARN, &serviceAccountToken{
		client: r.Client, namespace: env.Namespace, name: c.ServiceAccountName,
	}, roleSessionName(env.Namespace, c.ServiceAccountName))
	if err != nil {
		return nil, err
	}
	if c.EventsQueueURL != "" {
		b.ensureWatcher(c.EventsQueueURL, cfg)
	}
	return b.store(key+"|"+c.Bucket+"|"+s3Prefix(c), cfg, c.Bucket, s3Prefix(c)), nil
}

// roleConfig returns the AWS configuration that assumes roleARN with tokens of
// a ServiceAccount, cached per key so credentials are refreshed, not re-created.
func (b *S3Backend) roleConfig(ctx context.Context, key, region, roleARN string, token stscreds.IdentityTokenRetriever, session string) (aws.Config, error) {
	b.mu.Lock()
	cfg, ok := b.configs[key]
	b.mu.Unlock()
	if ok {
		return cfg, nil
	}
	base, err := b.awsConfig(ctx, region)
	if err != nil {
		return aws.Config{}, fmt.Errorf("failed to load AWS configuration: %w", err)
	}
	cfg = base.Copy()
	cfg.Credentials = aws.NewCredentialsCache(stscreds.NewWebIdentityRoleProvider(sts.NewFromConfig(base), roleARN, token,
		func(o *stscreds.WebIdentityRoleOptions) { o.RoleSessionName = session }))
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.configs == nil {
		b.configs = map[string]aws.Config{}
	}
	if existing, ok := b.configs[key]; ok {
		return existing, nil
	}
	b.configs[key] = cfg
	return cfg, nil
}

// s3Backend returns the S3 runtime, creating it on first use.
func (r *GitHubEnvironmentReconciler) s3Backend() *S3Backend {
	r.s3Once.Do(func() {
		if r.S3 == nil {
			r.S3 = &S3Backend{}
		}
	})
	return r.S3
}

var sessionNameInvalid = regexp.MustCompile(`[^\w+=,.@-]`)

// roleSessionName names the STS session after the namespace and ServiceAccount
// (visible in CloudTrail), within STS's 64 character limit.
func roleSessionName(namespace, sa string) string {
	n := sessionNameInvalid.ReplaceAllString("env-ctrl@"+namespace+"."+sa, "-")
	if len(n) > 64 {
		n = n[:64]
	}
	return n
}

// serviceAccountToken requests ServiceAccount tokens for STS.
type serviceAccountToken struct {
	client    client.Client
	namespace string
	name      string
}

// GetIdentityToken implements stscreds.IdentityTokenRetriever.
func (t *serviceAccountToken) GetIdentityToken() ([]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), tokenRequestTimeout)
	defer cancel()
	tr := &authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{
		Audiences:         []string{s3TokenAudience},
		ExpirationSeconds: k8sptr.To(int64(s3TokenExpiration.Seconds())),
	}}
	sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: t.namespace, Name: t.name}}
	if err := t.client.SubResource("token").Create(ctx, sa, tr); err != nil {
		return nil, fmt.Errorf("failed to request a token for ServiceAccount %s/%s: %w", t.namespace, t.name, err)
	}
	return []byte(tr.Status.Token), nil
}

// s3EventsHandler returns the Handle function of the queue watchers: it maps
// changed objects to the Environments that read them (same bucket, prefix,
// project and deployment name, across every tier) and sends them to events.
func (r *GitHubEnvironmentReconciler) s3EventsHandler(events chan<- event.GenericEvent) func(context.Context, []s3store.ObjectRef) {
	return func(ctx context.Context, objects []s3store.ObjectRef) {
		if len(objects) == 0 {
			return
		}
		envs := &kuberikv1alpha1.EnvironmentList{}
		if err := r.List(ctx, envs); err != nil {
			log.FromContext(ctx).Error(err, "Failed to list Environments for S3 change events")
			return
		}
		for i := range envs.Items {
			e := &envs.Items[i]
			c := e.Spec.Backend.S3
			if e.Spec.Backend.Type != backendTypeS3 || c == nil {
				continue
			}
			task := formatDeploymentTask(ensureKuberikPrefix(e.Spec.Name))
			for _, o := range objects {
				if o.Bucket != "" && o.Bucket != c.Bucket {
					continue
				}
				owner, repo, t, _, _, ok := s3store.ParseKey(s3Prefix(c), o.Key)
				if !ok || t != task || owner+"/"+repo != e.Spec.Backend.Project {
					continue
				}
				select {
				case events <- event.GenericEvent{Object: e}:
				case <-ctx.Done():
					return
				}
				break
			}
		}
	}
}
