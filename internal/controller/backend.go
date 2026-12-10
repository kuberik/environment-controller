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
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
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
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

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
	// defaultS3Prefix is the key prefix when the store's spec.s3.prefix is empty.
	defaultS3Prefix = "environments"
	// s3TokenExpiration is the lifetime of requested ServiceAccount tokens.
	s3TokenExpiration = time.Hour
	// s3RequestTimeout bounds one S3 request, so an endpoint that accepts
	// connections but never answers cannot hold a reconcile worker forever.
	s3RequestTimeout = 30 * time.Second
	// sqsRequestTimeout bounds one SQS request; it exceeds the 20s long poll.
	sqsRequestTimeout = 40 * time.Second
	// tokenRequestTimeout bounds one TokenRequest call.
	tokenRequestTimeout = 30 * time.Second
)

// supportedBackend reports whether the controller handles a backend type.
func supportedBackend(t string) bool {
	return t == backendTypeGitHub || t == backendTypeS3
}

// S3Backend is the runtime of the "s3" Environment backend. Everything about
// the bucket (name, region, endpoint, prefix, credentials, events queue) comes
// from each Environment's EnvironmentStore; this only caches clients and runs the
// event watchers. It is a leader-only manager Runnable: queue watchers run while it
// is started.
type S3Backend struct {
	// LoadAWSConfig returns the base AWS configuration for a region (tests
	// inject one). Nil means config.LoadDefaultConfig with that region.
	LoadAWSConfig func(ctx context.Context, region string) (aws.Config, error)
	// NewObjectAPI builds the S3 client for a configuration and endpoint
	// ("" for AWS; tests inject a fake). Nil means s3.NewFromConfig.
	NewObjectAPI func(cfg aws.Config, endpoint string) s3store.ObjectAPI
	// NewQueueAPI builds the SQS client for a configuration. Nil means sqs.NewFromConfig.
	NewQueueAPI func(aws.Config) s3store.QueueAPI

	// PruneInterval is how often watchers of queues no store names any more
	// are stopped (default 30s).
	PruneInterval time.Duration

	mu       sync.Mutex
	stores   map[string]*s3store.Store
	configs  map[string]aws.Config    // credentials per namespace/ServiceAccount/role/region
	watchers map[string]*queueWatcher // queue URL -> running watcher
	ctx      context.Context          // set while started
	handle   func(context.Context, []s3store.ObjectRef)
	// wanted returns, per queue URL, the stores ("namespace/name") that name
	// it and are used by an s3 Environment.
	wanted func(context.Context) (map[string]map[string]bool, error)
}

// queueWatcher is a running watcher, started for store with the credentials
// identified by credentials.
type queueWatcher struct {
	store, credentials string
	cancel             context.CancelFunc
}

// NeedLeaderElection implements manager.LeaderElectionRunnable: queue messages
// are consumed by the leader only.
func (b *S3Backend) NeedLeaderElection() bool { return true }

// Start implements manager.Runnable.
func (b *S3Backend) Start(ctx context.Context) error {
	b.mu.Lock()
	b.ctx = ctx
	b.mu.Unlock()
	interval := b.PruneInterval
	if interval <= 0 {
		interval = 30 * time.Second
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			b.mu.Lock()
			b.ctx = nil
			b.watchers = nil
			b.mu.Unlock()
			return nil
		case <-t.C:
			b.prune(ctx)
		}
	}
}

// prune stops the watchers of queues that no store names any more, and of
// queues whose store no longer names them (another store may take over).
func (b *S3Backend) prune(ctx context.Context) {
	if b.wanted == nil {
		return
	}
	wanted, err := b.wanted(ctx)
	if err != nil {
		log.FromContext(ctx).Error(err, "Failed to list the events queues of EnvironmentStores")
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for queueURL, w := range b.watchers {
		if !wanted[queueURL][w.store] {
			w.cancel()
			delete(b.watchers, queueURL)
		}
	}
}

func (b *S3Backend) awsConfig(ctx context.Context, region string) (aws.Config, error) {
	if b.LoadAWSConfig != nil {
		return b.LoadAWSConfig(ctx, region)
	}
	return awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(region))
}

func (b *S3Backend) store(key string, cfg aws.Config, l s3Location) *s3store.Store {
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
		api = b.NewObjectAPI(cfg, l.endpoint)
	} else {
		api = awss3.NewFromConfig(cfg, func(o *awss3.Options) {
			o.HTTPClient = awshttp.NewBuildableClient().WithTimeout(s3RequestTimeout)
			if l.endpoint != "" {
				o.BaseEndpoint = aws.String(l.endpoint)
				o.UsePathStyle = true
			}
		})
	}
	s := s3store.NewStore(api, l.bucket, l.prefix)
	b.stores[key] = s
	return s
}

var queueRegion = regexp.MustCompile(`^https://sqs[.-]([a-z0-9-]+)\.amazonaws\.com/`)

// queueEndpoint returns the SQS endpoint of a queue URL outside AWS (such as
// LocalStack's), nil for AWS queues: the SDK resolves those from the region
// and never sends requests to the queue URL's host.
func queueEndpoint(queueURL string) *string {
	u, err := url.Parse(queueURL)
	if err != nil || u.Host == "" {
		return nil
	}
	h := u.Hostname()
	if h == "amazonaws.com" || strings.HasSuffix(h, ".amazonaws.com") || strings.HasSuffix(h, ".amazonaws.com.cn") {
		return nil
	}
	return aws.String(u.Scheme + "://" + u.Host)
}

// ensureWatcher starts one watcher per queue URL while the backend is started,
// with the credentials of the first store that names the queue. When that
// store's credentials change (rotated keys, another role), the watcher is
// restarted with the new ones.
func (b *S3Backend) ensureWatcher(queueURL, store, credentials string, cfg aws.Config) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.ctx == nil || b.handle == nil {
		return
	}
	if w, ok := b.watchers[queueURL]; ok {
		if w.store != store || w.credentials == credentials {
			return
		}
		w.cancel()
	}
	if b.watchers == nil {
		b.watchers = map[string]*queueWatcher{}
	}
	ctx, cancel := context.WithCancel(b.ctx)
	b.watchers[queueURL] = &queueWatcher{store: store, credentials: credentials, cancel: cancel}
	cfg = cfg.Copy()
	if m := queueRegion.FindStringSubmatch(queueURL); m != nil {
		cfg.Region = m[1]
	}
	cfg.BaseEndpoint = queueEndpoint(queueURL)
	var api s3store.QueueAPI
	if b.NewQueueAPI != nil {
		api = b.NewQueueAPI(cfg)
	} else {
		api = sqs.NewFromConfig(cfg, func(o *sqs.Options) {
			o.HTTPClient = awshttp.NewBuildableClient().WithTimeout(sqsRequestTimeout)
		})
	}
	w := &s3store.Watcher{API: api, QueueURL: queueURL, Handle: b.handle}
	go func() { _ = w.Start(ctx) }()
}

// invalidate drops cached listings of changed objects in every store.
func (b *S3Backend) invalidate(objects []s3store.ObjectRef) {
	b.mu.Lock()
	stores := make([]*s3store.Store, 0, len(b.stores))
	for _, s := range b.stores {
		stores = append(stores, s)
	}
	b.mu.Unlock()
	for _, s := range stores {
		for _, o := range objects {
			s.Invalidate(o.Bucket, o.Key)
		}
	}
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

// s3Location is the resolved location and credentials of an s3 backend.
type s3Location struct {
	bucket, region, endpoint, prefix string
	serviceAccountName, secret       string
	eventsQueueURL                   string
}

// s3LocationOf resolves an Environment's s3 backend from the EnvironmentStore
// named by spec.backend.storeRef in the Environment's namespace.
func s3LocationOf(ctx context.Context, c client.Reader, env *kuberikv1alpha1.Environment) (s3Location, error) {
	var l s3Location
	ref := env.Spec.Backend.StoreRef
	if ref == nil || ref.Name == "" {
		return l, errors.New("the s3 backend requires spec.backend.storeRef")
	}
	store := &kuberikv1alpha1.EnvironmentStore{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: env.Namespace, Name: ref.Name}, store); err != nil {
		return l, fmt.Errorf("failed to get EnvironmentStore %s: %w", ref.Name, err)
	}
	s3 := store.Spec.S3
	l = s3Location{
		bucket: s3.Bucket, region: s3.Region, endpoint: s3.Endpoint, prefix: s3.Prefix,
		serviceAccountName: s3.ServiceAccountName, eventsQueueURL: s3.EventsQueueURL,
	}
	if s3.SecretRef != nil {
		l.secret = s3.SecretRef.Name
	}
	if l.prefix == "" {
		l.prefix = defaultS3Prefix
	}
	if l.bucket == "" || l.region == "" {
		return l, fmt.Errorf("EnvironmentStore %s requires spec.s3.bucket and spec.s3.region", ref.Name)
	}
	if (l.secret == "") == (l.serviceAccountName == "") {
		return l, fmt.Errorf("EnvironmentStore %s requires exactly one of spec.s3.secretRef or spec.s3.serviceAccountName", ref.Name)
	}
	return l, nil
}

// storeToEnvironments maps an EnvironmentStore to the Environments of its
// namespace that refer to it, so a changed location, queue or credential takes
// effect at once.
func (r *GitHubEnvironmentReconciler) storeToEnvironments(ctx context.Context, obj client.Object) []reconcile.Request {
	envs := &kuberikv1alpha1.EnvironmentList{}
	if err := r.List(ctx, envs, client.InNamespace(obj.GetNamespace())); err != nil {
		return nil
	}
	var reqs []reconcile.Request
	for i := range envs.Items {
		ref := envs.Items[i].Spec.Backend.StoreRef
		if envs.Items[i].Spec.Backend.Type != backendTypeS3 || ref == nil || ref.Name != obj.GetName() {
			continue
		}
		reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&envs.Items[i])})
	}
	return reqs
}

// getS3Store returns the S3 store for an Environment. Credentials come from
// its EnvironmentStore: spec.s3.serviceAccountName (workload identity: the
// controller requests a token for that ServiceAccount, audience
// sts.amazonaws.com, and assumes the role in its eks.amazonaws.com/role-arn
// annotation) or the static keys in spec.s3.secretRef. Stores and their
// credentials live in the Environment's namespace, so each namespace reaches
// only what its own role or keys allow.
// It also starts the watcher of the events queue.
func (r *GitHubEnvironmentReconciler) getS3Store(ctx context.Context, env *kuberikv1alpha1.Environment) (deploymentsAPI, error) {
	l, err := s3LocationOf(ctx, r.Client, env)
	if err != nil {
		return nil, err
	}
	b := r.s3Backend()
	var cfg aws.Config
	var key string
	if l.serviceAccountName != "" {
		cfg, key, err = r.workloadIdentityConfig(ctx, b, env.Namespace, l)
	} else {
		cfg, key, err = r.staticKeysConfig(ctx, b, env.Namespace, l)
	}
	if err != nil {
		return nil, err
	}
	if l.eventsQueueURL != "" {
		b.ensureWatcher(l.eventsQueueURL, env.Namespace+"/"+env.Spec.Backend.StoreRef.Name, key, cfg)
	}
	return b.store(strings.Join([]string{key, l.endpoint, l.bucket, l.prefix}, "|"), cfg, l), nil
}

func (r *GitHubEnvironmentReconciler) reader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func (r *GitHubEnvironmentReconciler) workloadIdentityConfig(ctx context.Context, b *S3Backend, namespace string, l s3Location) (aws.Config, string, error) {
	sa := &corev1.ServiceAccount{}
	if err := r.reader().Get(ctx, types.NamespacedName{Namespace: namespace, Name: l.serviceAccountName}, sa); err != nil {
		return aws.Config{}, "", fmt.Errorf("failed to get ServiceAccount %s: %w", l.serviceAccountName, err)
	}
	roleARN := sa.Annotations[RoleARNAnnotation]
	if roleARN == "" {
		return aws.Config{}, "", fmt.Errorf("ServiceAccount %s has no %s annotation", l.serviceAccountName, RoleARNAnnotation)
	}
	key := strings.Join([]string{"sa", namespace, l.serviceAccountName, roleARN, l.region}, "|")
	cfg, err := b.roleConfig(ctx, key, l.region, roleARN, &serviceAccountToken{
		client: r.Client, namespace: namespace, name: l.serviceAccountName,
	}, roleSessionName(namespace, l.serviceAccountName))
	return cfg, key, err
}

// staticKeysConfig builds credentials from a Secret's accessKeyID,
// secretAccessKey and optional sessionToken. The Secret's resourceVersion is
// part of the cache key, so rotated keys are picked up.
func (r *GitHubEnvironmentReconciler) staticKeysConfig(ctx context.Context, b *S3Backend, namespace string, l s3Location) (aws.Config, string, error) {
	secret := &corev1.Secret{}
	if err := r.Get(ctx, types.NamespacedName{Namespace: namespace, Name: l.secret}, secret); err != nil {
		return aws.Config{}, "", fmt.Errorf("failed to get s3 credentials Secret %s: %w", l.secret, err)
	}
	id, key := string(secret.Data["accessKeyID"]), string(secret.Data["secretAccessKey"])
	if id == "" || key == "" {
		return aws.Config{}, "", fmt.Errorf("s3 credentials Secret %s needs keys accessKeyID and secretAccessKey", l.secret)
	}
	cacheKey := strings.Join([]string{"secret", namespace, l.secret, secret.ResourceVersion, l.region}, "|")
	b.mu.Lock()
	cfg, ok := b.configs[cacheKey]
	b.mu.Unlock()
	if ok {
		return cfg, cacheKey, nil
	}
	base, err := b.awsConfig(ctx, l.region)
	if err != nil {
		return aws.Config{}, "", fmt.Errorf("failed to load AWS configuration: %w", err)
	}
	cfg = base.Copy()
	cfg.Credentials = aws.NewCredentialsCache(credentials.NewStaticCredentialsProvider(id, key, string(secret.Data["sessionToken"])))
	b.mu.Lock()
	if b.configs == nil {
		b.configs = map[string]aws.Config{}
	}
	b.configs[cacheKey] = cfg
	b.mu.Unlock()
	return cfg, cacheKey, nil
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

// wantedQueues returns, per events queue URL, the EnvironmentStores
// ("namespace/name") that name it and are used by at least one s3 Environment.
func (r *GitHubEnvironmentReconciler) wantedQueues(ctx context.Context) (map[string]map[string]bool, error) {
	envs := &kuberikv1alpha1.EnvironmentList{}
	if err := r.List(ctx, envs); err != nil {
		return nil, err
	}
	used := map[types.NamespacedName]bool{}
	for i := range envs.Items {
		e := &envs.Items[i]
		if e.Spec.Backend.Type == backendTypeS3 && e.Spec.Backend.StoreRef != nil {
			used[types.NamespacedName{Namespace: e.Namespace, Name: e.Spec.Backend.StoreRef.Name}] = true
		}
	}
	stores := &kuberikv1alpha1.EnvironmentStoreList{}
	if err := r.List(ctx, stores); err != nil {
		return nil, err
	}
	wanted := map[string]map[string]bool{}
	for i := range stores.Items {
		s := &stores.Items[i]
		q := s.Spec.S3.EventsQueueURL
		if q == "" || !used[client.ObjectKeyFromObject(s)] {
			continue
		}
		if wanted[q] == nil {
			wanted[q] = map[string]bool{}
		}
		wanted[q][s.Namespace+"/"+s.Name] = true
	}
	return wanted, nil
}

// s3EventsHandler returns the Handle function of the queue watchers: it maps
// changed objects to the Environments that read them (same bucket, prefix,
// project and deployment name, across every tier) and sends them to events.
func (r *GitHubEnvironmentReconciler) s3EventsHandler(events chan<- event.GenericEvent) func(context.Context, []s3store.ObjectRef) {
	return func(ctx context.Context, objects []s3store.ObjectRef) {
		if len(objects) == 0 {
			return
		}
		// The reconciles below must read these changes, not a listing cached
		// within ListTTL before the change.
		r.s3Backend().invalidate(objects)
		envs := &kuberikv1alpha1.EnvironmentList{}
		if err := r.List(ctx, envs); err != nil {
			log.FromContext(ctx).Error(err, "Failed to list Environments for S3 change events")
			return
		}
		for i := range envs.Items {
			e := &envs.Items[i]
			if e.Spec.Backend.Type != backendTypeS3 {
				continue
			}
			l, err := s3LocationOf(ctx, r.Client, e)
			if err != nil {
				continue
			}
			task := formatDeploymentTask(ensureKuberikPrefix(e.Spec.Name))
			for _, o := range objects {
				if o.Bucket != "" && o.Bucket != l.bucket {
					continue
				}
				owner, repo, t, _, _, ok := s3store.ParseKey(l.prefix, o.Key)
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
