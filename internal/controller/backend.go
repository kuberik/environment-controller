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
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials/stscreds"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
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
	// s3TokenExpiration is the lifetime of requested ServiceAccount tokens.
	s3TokenExpiration = time.Hour
	// tokenRequestTimeout bounds one TokenRequest call.
	tokenRequestTimeout = 30 * time.Second
)

// supportedBackend reports whether the controller handles a backend type.
func supportedBackend(t string) bool {
	return t == backendTypeGitHub || t == backendTypeS3
}

// S3Backend configures the "s3" Environment backend.
type S3Backend struct {
	// Bucket holds the deployments of every Environment using the s3 backend.
	Bucket string
	// Prefix is prepended to every object key.
	Prefix string
	// AWSConfig is the controller's own AWS configuration (region, and the
	// credentials used when AllowControllerCredentials is set).
	AWSConfig aws.Config
	// AllowControllerCredentials lets Environments without
	// spec.backend.serviceAccountName use the controller's own AWS credentials.
	// Off by default: every namespace then needs its own IAM role, so IAM
	// decides which project prefixes a namespace may touch.
	AllowControllerCredentials bool
	// NewObjectAPI builds the S3 client for a configuration (tests inject a
	// fake). Nil means s3.NewFromConfig.
	NewObjectAPI func(aws.Config) s3store.ObjectAPI
	// Events, when set, is started with the manager and turns S3 change events
	// into reconciles of the affected Environments.
	Events *s3store.Watcher

	mu     sync.Mutex
	stores map[string]*s3store.Store
}

func (b *S3Backend) store(key string, cfg aws.Config) *s3store.Store {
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
	s := s3store.NewStore(api, b.Bucket, b.Prefix)
	b.stores[key] = s
	return s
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

// getS3Store returns the S3 store for an Environment, with the credentials of
// spec.backend.serviceAccountName: the controller requests a token for that
// ServiceAccount (audience sts.amazonaws.com) and exchanges it for the IAM role
// in its eks.amazonaws.com/role-arn annotation, so each namespace reaches only
// what its own role allows.
func (r *GitHubEnvironmentReconciler) getS3Store(ctx context.Context, env *kuberikv1alpha1.Environment) (deploymentsAPI, error) {
	b := r.S3
	if b == nil || b.Bucket == "" {
		return nil, errors.New("the s3 backend is not configured on this controller (--s3-bucket)")
	}
	saName := env.Spec.Backend.ServiceAccountName
	if saName == "" {
		if !b.AllowControllerCredentials {
			return nil, errors.New("spec.backend.serviceAccountName is required for the s3 backend")
		}
		return b.store("controller", b.AWSConfig), nil
	}
	sa := &corev1.ServiceAccount{}
	reader := r.APIReader
	if reader == nil {
		reader = r.Client
	}
	if err := reader.Get(ctx, types.NamespacedName{Namespace: env.Namespace, Name: saName}, sa); err != nil {
		return nil, fmt.Errorf("failed to get ServiceAccount %s: %w", saName, err)
	}
	roleARN := sa.Annotations[RoleARNAnnotation]
	if roleARN == "" {
		return nil, fmt.Errorf("ServiceAccount %s has no %s annotation", saName, RoleARNAnnotation)
	}
	key := env.Namespace + "/" + saName + "/" + roleARN
	b.mu.Lock()
	s, ok := b.stores[key]
	b.mu.Unlock()
	if ok {
		return s, nil
	}
	cfg := b.AWSConfig.Copy()
	retriever := &serviceAccountToken{client: r.Client, namespace: env.Namespace, name: saName}
	provider := stscreds.NewWebIdentityRoleProvider(sts.NewFromConfig(b.AWSConfig), roleARN, retriever,
		func(o *stscreds.WebIdentityRoleOptions) { o.RoleSessionName = roleSessionName(env.Namespace, saName) })
	cfg.Credentials = aws.NewCredentialsCache(provider)
	return b.store(key, cfg), nil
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

// s3EventsHandler returns the Handle function of the S3 event watcher: it maps
// changed objects to the Environments that read them (same project and
// deployment name, across every tier) and sends them to events.
func (r *GitHubEnvironmentReconciler) s3EventsHandler(events chan<- event.GenericEvent) func(context.Context, []s3store.ObjectRef) {
	return func(ctx context.Context, objects []s3store.ObjectRef) {
		type taskKey struct{ project, task string }
		changed := map[taskKey]bool{}
		for _, o := range objects {
			if o.Bucket != "" && o.Bucket != r.S3.Bucket {
				continue
			}
			owner, repo, task, _, _, ok := s3store.ParseKey(r.S3.Prefix, o.Key)
			if ok {
				changed[taskKey{owner + "/" + repo, task}] = true
			}
		}
		if len(changed) == 0 {
			return
		}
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
			if changed[taskKey{e.Spec.Backend.Project, formatDeploymentTask(ensureKuberikPrefix(e.Spec.Name))}] {
				select {
				case events <- event.GenericEvent{Object: e}:
				case <-ctx.Done():
					return
				}
			}
		}
	}
}
