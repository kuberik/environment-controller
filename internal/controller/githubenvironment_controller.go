/*
Copyright 2025.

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
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/go-github/v62/github"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	k8sptr "k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	controllerruntimectrl "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	kuberikv1alpha1 "github.com/kuberik/environment-controller/api/v1alpha1"
	"github.com/kuberik/environment-controller/internal/wave"
	releasev1alpha1 "github.com/kuberik/release-controller/api/v1alpha1"
	kuberikrolloutv1alpha1 "github.com/kuberik/rollout-controller/api/v1alpha1"
)

const (
	// backendTypeGitHub is the Environment backend type handled by this controller
	backendTypeGitHub = "github"

	// defaultSecretName is the GitHub token Secret used when Backend.Secret is unset.
	defaultSecretName = "github-token"
	// productionEnvironment is the environment that is reported to GitHub as a production environment
	productionEnvironment = "prod"
	// rolloutDashboardServiceName is the name of the rollout-dashboard service in the controller's namespace
	rolloutDashboardServiceName = "rollout-dashboard"

	schemeHTTP  = "http"
	schemeHTTPS = "https"
)

// GitHub deployment status states
const (
	githubStateSuccess    = "success"
	githubStateFailure    = "failure"
	githubStateInProgress = "in_progress"
	githubStateInactive   = "inactive"
	githubStatePending    = "pending"
)

// Bake status prefixes used in GitHub deployment status descriptions ("Status: message")
const (
	statusPrefixBakeSucceeded = "Bake succeeded"
	statusPrefixBakeFailed    = "Bake failed"
	statusPrefixBaking        = "Baking in progress"
	statusPrefixBakeCancelled = "Bake cancelled"
	statusPrefixDeploying     = "Deploying"
)

// deploymentPayload represents the payload stored in GitHub deployments
// Only immutable data should be stored here since GitHub deployments cannot be updated
type deploymentPayload struct {
	ID      string                              `json:"id"`                // History entry ID (immutable)
	Version *kuberikrolloutv1alpha1.VersionInfo `json:"version,omitempty"` // Version information (immutable)

	// Sites and waves. Every new deployment carries them; deployments written
	// before sites existed have none and are read as site "default", wave 1
	// (see extractDeploymentPayload).
	Site      string `json:"site,omitempty"`      // Effective site that created the deployment
	Wave      int32  `json:"wave,omitempty"`      // Effective wave of the site at creation
	Lockstep  bool   `json:"lockstep,omitempty"`  // Lockstep flag of the site at creation
	Selection bool   `json:"selection,omitempty"` // Written by the wave leader (selection record)

	// Owner is the Environment that created the deployment (see ownership.go).
	// Absent on deployments written before ownership existed.
	Owner *deploymentOwner `json:"owner,omitempty"`
}

// deploymentKey represents a unique key for mapping deployments by ID and environment
type deploymentKey struct {
	ID          string
	Environment string
	// Site is the payload site; Rollout history IDs are per-cluster sequences,
	// so two sites collide on ID.
	Site string
	// Owner is the payload owner, the zero value when none was recorded.
	Owner deploymentOwner
}

// GitHubEnvironmentReconciler reconciles an Environment object for GitHub backend
type GitHubEnvironmentReconciler struct {
	client.Client
	Scheme         *runtime.Scheme
	CacheTransport http.RoundTripper

	// DefaultSite is the site used by Environments that do not set spec.site
	// (cmd/main.go fills it from --default-site / $SITE). Empty means
	// DefaultSiteName.
	DefaultSite string

	// ClusterID identifies this cluster in deployment ownership. Empty means the
	// UID of namespace kube-system, read on first use (tests may set it).
	ClusterID string
	clusterMu sync.Mutex
	// APIReader reads the cluster identity uncached (the manager cache has no
	// Namespace informer). Nil falls back to Client (tests).
	APIReader client.Reader

	// MaxConcurrentReconciles is the number of parallel reconciles (cmd/main.go
	// --max-concurrent-reconciles). Values below 1 mean 1.
	MaxConcurrentReconciles int

	// GitHubBaseURL overrides the GitHub API base URL (tests point it at a fake
	// server). Empty means api.github.com.
	GitHubBaseURL string

	// Recorder emits events (optional; nil disables events).
	Recorder record.EventRecorder

	// S3 is the runtime of the s3 backend (clients, queue watchers). Its
	// configuration lives on each Environment. Nil means a default one.
	S3     *S3Backend
	s3Once sync.Once
}

// +kubebuilder:rbac:groups=environments.kuberik.com,resources=environments,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=environments.kuberik.com,resources=environments/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=environments.kuberik.com,resources=environments/finalizers,verbs=update
// +kubebuilder:rbac:groups=environments.kuberik.com,resources=environmentstores,verbs=get;list;watch
// +kubebuilder:rbac:groups=kuberik.com,resources=rolloutgates,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=kuberik.com,resources=rollouts,verbs=get;list;watch
// +kubebuilder:rbac:groups=kuberik.com,resources=releaseslices,verbs=get;list;watch
// +kubebuilder:rbac:groups=networking.k8s.io,resources=ingresses,verbs=get;list;watch
// +kubebuilder:rbac:groups=gateway.networking.k8s.io,resources=httproutes,verbs=get;list;watch
// +kubebuilder:rbac:groups=gateway.networking.k8s.io,resources=gateways,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=services,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=namespaces,verbs=get
// +kubebuilder:rbac:groups="",resources=serviceaccounts,verbs=get
// +kubebuilder:rbac:groups="",resources=serviceaccounts/token,verbs=create
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
func (r *GitHubEnvironmentReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	// Fetch the Environment instance
	deployment := &kuberikv1alpha1.Environment{}
	err := r.Get(ctx, req.NamespacedName, deployment)
	if err != nil {
		if client.IgnoreNotFound(err) != nil {
			logger.Error(err, "Failed to get Environment")
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// Deletion: post the deregistration marker, then release the finalizer.
	if !deployment.DeletionTimestamp.IsZero() {
		return r.reconcileDelete(ctx, deployment)
	}

	res, err := r.reconcileEnvironment(ctx, deployment)
	// Surface GitHub credential problems on the Environment: Ready=False on a
	// token failure, cleared after a clean reconcile. Other errors leave it as is.
	if condErr := r.reportGitHubAuth(ctx, deployment, err); condErr != nil && err == nil {
		return ctrl.Result{}, condErr
	}
	return res, err
}

// reconcileEnvironment is the reconcile of a live (not deleting) Environment.
func (r *GitHubEnvironmentReconciler) reconcileEnvironment(ctx context.Context, deployment *kuberikv1alpha1.Environment) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	// One status fetch per GitHub deployment per reconcile (see readMembers).
	ctx = withReconcileCache(ctx)

	// Every Environment carries the deregistration finalizer.
	if err := r.addFinalizer(ctx, deployment); err != nil {
		return ctrl.Result{}, err
	}

	// Validate backend
	if !supportedBackend(deployment.Spec.Backend.Type) {
		return ctrl.Result{}, fmt.Errorf("unsupported backend: %s", deployment.Spec.Backend.Type)
	}

	// Report deprecations first so a missing Rollout/Secret does not hide them.
	if err := r.reconcileDeprecations(ctx, deployment); err != nil {
		return ctrl.Result{}, err
	}

	// Get the referenced Rollout to get the current version
	rollout, err := r.getReferencedRollout(ctx, deployment)
	if err != nil {
		logger.Error(err, "Failed to get referenced Rollout")
		return ctrl.Result{}, err
	}

	// Get the backend's deployment store
	githubClient, err := r.getBackend(ctx, deployment)
	if err != nil {
		logger.Error(err, "Failed to get backend client")
		return ctrl.Result{}, err
	}

	// Site changes (deregister the old site, record the new identity)
	if err := r.reconcileSiteChange(ctx, githubClient, deployment); err != nil {
		logger.Error(err, "Failed to reconcile site change")
		return ctrl.Result{}, err
	}

	// One Environment owns a deployment name + tier + site. A second one posts
	// nothing to GitHub and keeps its gate closed.
	owner, repo, err := parseProject(deployment.Spec.Backend.Project)
	if err != nil {
		return ctrl.Result{}, err
	}
	self, err := r.selfOwner(ctx, deployment)
	if err != nil {
		return ctrl.Result{}, err
	}
	conflict, err := r.findSiteConflict(ctx, githubClient, owner, repo, ensureKuberikPrefix(deployment.Spec.Name), deployment.Spec.Environment, r.effectiveSite(deployment), self)
	if err != nil {
		logger.Error(err, "Failed to check site ownership")
		return ctrl.Result{}, err
	}
	if conflict != nil && deployment.Annotations[SiteTakeOverAnnotation] == annotationTrue {
		if err := r.takeOverSite(ctx, githubClient, deployment, self); err != nil {
			logger.Error(err, "Failed to take over site")
			return ctrl.Result{}, err
		}
		conflict, err = r.findSiteConflict(ctx, githubClient, owner, repo, ensureKuberikPrefix(deployment.Spec.Name), deployment.Spec.Environment, r.effectiveSite(deployment), self)
		if err != nil {
			logger.Error(err, "Failed to check site ownership")
			return ctrl.Result{}, err
		}
	}
	if conflict != nil {
		if err := r.reconcileDuplicateSite(ctx, deployment, *conflict); err != nil {
			return ctrl.Result{}, err
		}
		return r.requeueResult(ctx, deployment), nil
	}

	// Sync entire rollout history with GitHub deployments and statuses
	if err := r.syncDeploymentHistory(ctx, githubClient, deployment, rollout); err != nil {
		logger.Error(err, "Failed to sync deployment history")
		return ctrl.Result{}, err
	}

	// Build the environment graph
	graphData, err := r.buildEnvironmentGraph(ctx, deployment, githubClient)
	if err != nil {
		logger.Error(err, "Failed to build environment graph")
		return ctrl.Result{}, err
	}

	// Calculate and update Status
	if err := r.updateStatus(ctx, deployment, graphData); err != nil {
		logger.Error(err, "Failed to update Environment status")
		return ctrl.Result{}, err
	}

	// Create or update RolloutGate
	if err := r.createOrUpdateRolloutGate(ctx, deployment); err != nil {
		logger.Error(err, "Failed to create or update RolloutGate")
		return ctrl.Result{}, err
	}

	// Update allowed versions on RolloutGate with wave.Decide (status.wave and
	// conditions are written before the gate).
	if err := r.reconcileWave(ctx, githubClient, deployment, rollout); err != nil {
		logger.Error(err, "Failed to reconcile wave")
		return ctrl.Result{}, err
	}

	return r.requeueResult(ctx, deployment), nil
}

// requeueResult requeues at the configured interval (default 1 minute) to keep
// status updated.
func (r *GitHubEnvironmentReconciler) requeueResult(ctx context.Context, deployment *kuberikv1alpha1.Environment) ctrl.Result {
	logger := log.FromContext(ctx)
	requeueInterval := time.Minute // default
	if deployment.Spec.RequeueInterval != "" {
		parsed, err := time.ParseDuration(deployment.Spec.RequeueInterval)
		if err != nil {
			logger.Error(err, "Invalid RequeueInterval, using default", "interval", deployment.Spec.RequeueInterval)
		} else {
			requeueInterval = parsed
		}
	}
	return ctrl.Result{RequeueAfter: requeueInterval}
}

// controllerOptions returns the controller options derived from the reconciler.
func (r *GitHubEnvironmentReconciler) controllerOptions() controllerruntimectrl.Options {
	return controllerruntimectrl.Options{MaxConcurrentReconciles: max(r.MaxConcurrentReconciles, 1)}
}

// SetupWithManager sets up the controller with the Manager.
func (r *GitHubEnvironmentReconciler) SetupWithManager(mgr ctrl.Manager) error {
	b := ctrl.NewControllerManagedBy(mgr).
		For(&kuberikv1alpha1.Environment{}).
		Watches(
			&kuberikrolloutv1alpha1.Rollout{},
			handler.EnqueueRequestsFromMapFunc(r.rolloutToEnvironment),
		).
		Watches(
			&kuberikv1alpha1.EnvironmentStore{},
			handler.EnqueueRequestsFromMapFunc(r.storeToEnvironments),
		)
	// S3 change events (SQS queues named by Environments) reconcile the
	// Environments of a deployment name as soon as any cluster writes to it,
	// instead of at the next requeue.
	s3 := r.s3Backend()
	events := make(chan event.GenericEvent, 1024)
	s3.handle = r.s3EventsHandler(events)
	s3.wanted = r.wantedQueues
	b = b.WatchesRawSource(source.Channel(events, &handler.EnqueueRequestForObject{}))
	if err := mgr.Add(s3); err != nil {
		return err
	}
	// The ReleaseSlice catalogue is optional. Watch it at once when the kind is
	// served; otherwise start lazily: poll discovery and add the watch when the
	// CRD appears, so no restart is needed. Until then waves report
	// CandidatesUnresolved.
	served := func() bool { return releaseSliceServed(mgr.GetRESTMapper()) }
	sliceSource := func() source.Source {
		return source.Kind(mgr.GetCache(), client.Object(&releasev1alpha1.ReleaseSlice{}),
			handler.EnqueueRequestsFromMapFunc(r.releaseSliceToEnvironments))
	}
	if served() {
		b = b.WatchesRawSource(sliceSource())
		return b.Named("environment").WithOptions(r.controllerOptions()).Complete(r)
	}
	ctrl.Log.WithName("setup").Info("ReleaseSlice CRD not served; will watch release catalogues once it is")
	c, err := b.Named("environment").WithOptions(r.controllerOptions()).Build(r)
	if err != nil {
		return err
	}
	return mgr.Add(manager.RunnableFunc(func(ctx context.Context) error {
		return watchWhenServed(ctx, sliceWatchPollInterval, served, func() error { return c.Watch(sliceSource()) })
	}))
}

// sliceWatchPollInterval is how often discovery is polled for the ReleaseSlice CRD.
const sliceWatchPollInterval = 30 * time.Second

// watchWhenServed polls served every interval and calls register once it is
// true. A failing register is retried on the next tick.
func watchWhenServed(ctx context.Context, interval time.Duration, served func() bool, register func() error) error {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
			if !served() {
				continue
			}
			if err := register(); err != nil {
				ctrl.Log.WithName("setup").Error(err, "registering ReleaseSlice watch; will retry")
				continue
			}
			ctrl.Log.WithName("setup").Info("ReleaseSlice CRD is served; watching release catalogues")
			return nil
		}
	}
}

func releaseSliceServed(mapper meta.RESTMapper) bool {
	_, err := mapper.RESTMapping(schema.GroupKind{Group: releasev1alpha1.GroupVersion.Group, Kind: "ReleaseSlice"}, releasev1alpha1.GroupVersion.Version)
	return err == nil
}

// releaseSliceToEnvironments maps a ReleaseSlice to the Environments whose
// Rollout reads the slice's ReleaseSource, so a new build re-evaluates waves.
func (r *GitHubEnvironmentReconciler) releaseSliceToEnvironments(ctx context.Context, obj client.Object) []reconcile.Request {
	srcName := obj.GetLabels()[releasev1alpha1.ReleaseSourceLabel]
	if srcName == "" {
		return nil
	}
	var rollouts kuberikrolloutv1alpha1.RolloutList
	if err := r.List(ctx, &rollouts, client.InNamespace(obj.GetNamespace())); err != nil {
		return nil
	}
	var requests []reconcile.Request
	for i := range rollouts.Items {
		ro := &rollouts.Items[i]
		uses := ro.Spec.ReleaseSourceRef != nil && ro.Spec.ReleaseSourceRef.Name == srcName
		if !uses && ro.Status.ReleaseSource != nil && ro.Status.ReleaseSource.Name == srcName {
			uses = true
		}
		if uses {
			requests = append(requests, r.rolloutToEnvironment(ctx, ro)...)
		}
	}
	return requests
}

// rolloutToEnvironment maps a Rollout to all Environments that reference it
func (r *GitHubEnvironmentReconciler) rolloutToEnvironment(ctx context.Context, obj client.Object) []reconcile.Request {
	rollout := obj.(*kuberikrolloutv1alpha1.Rollout)
	requests := []reconcile.Request{}

	// List all Environments in the same namespace
	deploymentList := &kuberikv1alpha1.EnvironmentList{}
	if err := r.List(ctx, deploymentList, client.InNamespace(rollout.Namespace)); err != nil {
		return requests
	}

	// Find all Environments that reference this Rollout
	for i := range deploymentList.Items {
		deployment := &deploymentList.Items[i]
		if deployment.Spec.RolloutRef.Name == rollout.Name {
			requests = append(requests, reconcile.Request{
				NamespacedName: types.NamespacedName{
					Name:      deployment.Name,
					Namespace: deployment.Namespace,
				},
			})
		}
	}

	return requests
}

// getReferencedRollout gets the Rollout referenced by the Environment
// It uses the regular client which uses cache, but the cache should be kept up to date
// by the controller-runtime watch mechanism. For related environments, we want fresh data
// so we ensure we get the latest status.
func (r *GitHubEnvironmentReconciler) getReferencedRollout(ctx context.Context, deployment *kuberikv1alpha1.Environment) (*kuberikrolloutv1alpha1.Rollout, error) {
	rollout := &kuberikrolloutv1alpha1.Rollout{}
	err := r.Get(ctx, types.NamespacedName{
		Name:      deployment.Spec.RolloutRef.Name,
		Namespace: deployment.Namespace,
	}, rollout)
	if err != nil {
		return nil, fmt.Errorf("failed to get Rollout %s: %w", deployment.Spec.RolloutRef.Name, err)
	}
	return rollout, nil
}

// getGitHubClient creates a GitHub client using the token from the specified secret
// The client uses ghcache for conditional requests with caching to reduce API rate limit consumption
// ghcache automatically partitions the cache by auth header, ensuring proper token isolation
func (r *GitHubEnvironmentReconciler) getGitHubClient(ctx context.Context, deployment *kuberikv1alpha1.Environment) (*github.Client, error) {
	secretName := deployment.Spec.Backend.Secret
	if secretName == "" {
		secretName = defaultSecretName
	}

	secret := &corev1.Secret{}
	err := r.Get(ctx, types.NamespacedName{
		Name:      secretName,
		Namespace: deployment.Namespace,
	}, secret)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, &githubAuthError{Reason: ReasonGitHubTokenMissing,
				Message: fmt.Sprintf("Secret %s/%s not found", deployment.Namespace, secretName), err: err}
		}
		return nil, fmt.Errorf("failed to get GitHub token secret %s: %w", secretName, err)
	}

	token, exists := secret.Data["token"]
	if !exists {
		return nil, &githubAuthError{Reason: ReasonGitHubTokenMissing,
			Message: fmt.Sprintf("Secret %s/%s has no \"token\" key", deployment.Namespace, secretName),
			err:     fmt.Errorf("token key not found in secret %s", secretName)}
	}

	// Create HTTP client with ghcache transport
	// If CacheTransport is not set, use default transport (for tests)
	transport := r.CacheTransport
	if transport == nil {
		transport = http.DefaultTransport
	}

	httpClient := &http.Client{
		Transport: transport,
	}

	// Create GitHub client with OAuth2 authentication and caching
	gh := github.NewClient(httpClient).WithAuthToken(string(token))
	if r.GitHubBaseURL != "" {
		u, err := url.Parse(strings.TrimSuffix(r.GitHubBaseURL, "/") + "/")
		if err != nil {
			return nil, fmt.Errorf("invalid GitHub base URL %q: %w", r.GitHubBaseURL, err)
		}
		gh.BaseURL = u
	}
	return gh, nil
}

// createDeploymentStatus creates a GitHub deployment status for the given environment
func (r *GitHubEnvironmentReconciler) createDeploymentStatus(ctx context.Context, ghClient deploymentsAPI, environment *kuberikv1alpha1.Environment, deploymentID int64, state string, description string) error {
	owner, repo, err := parseProject(environment.Spec.Backend.Project)
	if err != nil {
		return err
	}

	// Ensure deployment name has kuberik prefix for GitHub
	deploymentName := ensureKuberikPrefix(environment.Spec.Name)
	// Format environment as "deploymentName/environment" for GitHub
	formattedEnv := formatDeploymentEnvironment(deploymentName, environment.Spec.Environment)

	// Get rollout-dashboard URL from ingress/gateway in controller's namespace
	// The URL will include the path /rollouts/<namespace>/<name>
	environmentURL := r.getRolloutDashboardURL(ctx, environment.Namespace, environment.Name)

	// Create deployment status request
	statusRequest := &github.DeploymentStatusRequest{
		State:       github.String(state),
		Description: github.String(description),
		Environment: &formattedEnv,
	}
	if environmentURL != "" {
		statusRequest.EnvironmentURL = github.String(environmentURL)
	}

	// Deployments share one GitHub environment across sites. With GitHub's
	// default auto_inactive a success on one site would mark every other site's
	// deployment inactive, so it is switched off.
	statusRequest.AutoInactive = github.Bool(false)

	// The cached statuses of this deployment are stale from here on.
	reconcileCacheFrom(ctx).invalidate(deploymentID)

	// Create the deployment status
	_, _, createErr := ghClient.CreateDeploymentStatus(ctx, owner, repo, deploymentID, statusRequest)
	if createErr != nil {
		return fmt.Errorf("failed to create deployment status: %w", createErr)
	}

	return nil
}

// getCurrentVersionFromRollout extracts the current version from the rollout's deployment history
func (r *GitHubEnvironmentReconciler) getCurrentVersionFromRollout(rollout *kuberikrolloutv1alpha1.Rollout) *string {
	// Get the most recent deployment from history
	if len(rollout.Status.History) == 0 {
		return nil
	}

	// The history is ordered with the most recent deployment first
	latestDeployment := rollout.Status.History[0]

	// Always use the Revision field from VersionInfo - if not available, return nil
	if latestDeployment.Version.Revision == nil {
		return nil
	}

	return latestDeployment.Version.Revision
}

// updateStatus updates the Environment status with all gathered information
func (r *GitHubEnvironmentReconciler) updateStatus(ctx context.Context, environment *kuberikv1alpha1.Environment, graphData *environmentGraphData) error {
	newStatus := environment.Status.DeepCopy()

	// Update current version - get from graphData history for current environment
	currentEnv, _ := wave.Canonical(environment.Spec.Environment)
	if history, ok := graphData.envHistory[currentEnv]; ok && len(history) > 0 {
		// History is already sorted descending
		if history[0].Version.Revision != nil {
			newStatus.CurrentVersion = *history[0].Version.Revision
		}
	}

	// Update environment infos
	environmentInfoList := r.buildEnvironmentInfos(environment, graphData)
	newStatus.EnvironmentInfos = environmentInfoList

	// Check if status changed
	needsUpdate := newStatus.CurrentVersion != environment.Status.CurrentVersion

	if !environmentInfosEqual(newStatus.EnvironmentInfos, environment.Status.EnvironmentInfos) {
		needsUpdate = true
	}

	// Note: RolloutGateRef is updated separately by createOrUpdateRolloutGate if changed,
	// but we should arguably handle it here if we want strictly single status update.
	// For now, let's stick to the plan of handling what we can here.
	// Actually, createOrUpdateRolloutGate assumes it can update status.
	// To strictly follow "update status first", we should probably separate creation from status update.
	// But let's leave RolloutGateRef update to its function for now as it's coupled with creation.

	if needsUpdate {
		// Update last status change time only when status actually changes
		now := metav1.Now()
		newStatus.LastStatusChangeTime = &now
		environment.Status = *newStatus
		return r.Status().Update(ctx, environment)
	}

	return nil
}

// buildEnvironmentInfos builds the list of environment infos from graph data
func (r *GitHubEnvironmentReconciler) buildEnvironmentInfos(environment *kuberikv1alpha1.Environment, graphData *environmentGraphData) []kuberikv1alpha1.EnvironmentInfo {
	if environment.Status.EnvironmentInfos == nil {
		environment.Status.EnvironmentInfos = []kuberikv1alpha1.EnvironmentInfo{}
	}

	// Make a deep copy of the environment infos.
	environmentInfoList := make([]kuberikv1alpha1.EnvironmentInfo, len(environment.Status.EnvironmentInfos))
	for i := range environment.Status.EnvironmentInfos {
		environmentInfoList[i] = *environment.Status.EnvironmentInfos[i].DeepCopy()
	}

	// Update or add environment infos with history from graphData
	for envName, info := range graphData.environmentInfos {
		// Get history for this environment
		history := []kuberikrolloutv1alpha1.DeploymentHistoryEntry{}
		if envHistory, exists := graphData.envHistory[envName]; exists {
			for _, entry := range envHistory {
				if entry.Version.Revision != nil && *entry.Version.Revision != "" {
					history = append(history, entry)
				}
			}
		}

		// Directly connected: the current tier and its neighbours among the tiers present.
		isDirectlyConnected := directlyConnected(environment.Spec.Environment, envName, graphData.environmentInfos)

		// If not directly connected, keep only the latest deployment history
		if !isDirectlyConnected && len(history) > 1 {
			// History is already sorted descending by ID/Revision in buildEnvironmentGraph
			history = []kuberikrolloutv1alpha1.DeploymentHistoryEntry{history[0]}
		}

		environmentInfoList = updateEnvironmentInfoWithHistory(environmentInfoList, envName, info.EnvironmentURL, history)
	}

	// Preserve existing environmentInfos... (same logic as before)
	// Actually we should just keep what we have in environmentInfoList since we copied from Status
	// and updateEnvironmentInfoWithHistory updates in place or appends.

	// Sort (same logic as before)
	// Tiers sort earliest first; unknown names after them, by latest history ID then name.
	maxIDMap := make(map[string]int64)
	for _, info := range environmentInfoList {
		maxIDMap[info.Environment] = getMaxHistoryID(info.History)
	}
	sort.SliceStable(environmentInfoList, func(i, j int) bool {
		envI := environmentInfoList[i].Environment
		envJ := environmentInfoList[j].Environment
		rI, rJ := wave.Rank(envI), wave.Rank(envJ)
		if (rI >= 0) != (rJ >= 0) {
			return rI >= 0
		}
		if rI != rJ {
			return rI < rJ
		}
		if maxIDMap[envI] != maxIDMap[envJ] {
			return maxIDMap[envI] > maxIDMap[envJ]
		}
		return envI < envJ
	})

	return environmentInfoList
}

// formatDeploymentTask formats the deployment name into the task format "deploy:<name>"
func formatDeploymentTask(deploymentName string) string {
	return fmt.Sprintf("deploy:%s", deploymentName)
}

// formatDeploymentEnvironment formats the environment as "deploymentName:environment"
func formatDeploymentEnvironment(deploymentName, environment string) string {
	return fmt.Sprintf("%s/%s", deploymentName, environment)
}

// parseProject parses the project string into owner and repo
func parseProject(project string) (owner, repo string, err error) {
	parts := strings.Split(project, "/")
	if len(parts) != 2 {
		return "", "", fmt.Errorf("invalid project format: %s", project)
	}
	return parts[0], parts[1], nil
}

// ensureKuberikPrefix ensures the deployment name starts with "kuberik" prefix, adding it if missing
func ensureKuberikPrefix(deploymentName string) string {
	if strings.HasPrefix(deploymentName, "kuberik/") {
		return deploymentName
	}
	return "kuberik/" + deploymentName
}

// getControllerNamespace gets the namespace where the controller is running.
// It reads from the service account namespace file, or falls back to environment variable.
func (r *GitHubEnvironmentReconciler) getControllerNamespace() string {
	// Try reading from service account namespace file (standard in Kubernetes pods)
	if data, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/namespace"); err == nil {
		if ns := strings.TrimSpace(string(data)); ns != "" {
			return ns
		}
	}
	// Fallback to environment variable
	if ns := os.Getenv("POD_NAMESPACE"); ns != "" {
		return ns
	}
	// Last resort: try WATCH_NAMESPACE (used by some operators)
	if ns := os.Getenv("WATCH_NAMESPACE"); ns != "" {
		return ns
	}
	return ""
}

// getRolloutDashboardURL finds the URL for rollout-dashboard service from ingress or gateway
// in the controller's namespace. Returns empty string if not found.
// The URL will have the path /rollouts/<deploymentNamespace>/<deploymentName> appended.
func (r *GitHubEnvironmentReconciler) getRolloutDashboardURL(ctx context.Context, deploymentNamespace, deploymentName string) string {
	// Get the controller's namespace
	controllerNamespace := r.getControllerNamespace()
	if controllerNamespace == "" {
		return ""
	}

	// First, check if rollout-dashboard service exists in controller's namespace
	svc := &corev1.Service{}
	err := r.Get(ctx, types.NamespacedName{
		Name:      rolloutDashboardServiceName,
		Namespace: controllerNamespace,
	}, svc)
	if err != nil {
		// Service doesn't exist, return empty
		return ""
	}

	// List all ingresses in the controller's namespace
	ingressList := &networkingv1.IngressList{}
	if err := r.List(ctx, ingressList, client.InNamespace(controllerNamespace)); err != nil {
		return ""
	}

	// Find ingress that points to rollout-dashboard service
	baseURL := dashboardBaseURLFromIngresses(ingressList.Items)

	if baseURL == "" {
		// Check Gateway API (HTTPRoute) if Ingress not found
		httpRouteList := &gatewayv1.HTTPRouteList{}
		if err := r.List(ctx, httpRouteList, client.InNamespace(controllerNamespace)); err != nil {
			return ""
		}

		// Find HTTPRoute that points to rollout-dashboard service
		baseURL = r.dashboardBaseURLFromHTTPRoutes(ctx, controllerNamespace, httpRouteList.Items)
	}

	if baseURL == "" {
		return ""
	}

	// Append the path: /rollouts/<deploymentNamespace>/<deploymentName>
	path := fmt.Sprintf("/rollouts/%s/%s", deploymentNamespace, deploymentName)
	return fmt.Sprintf("%s%s", baseURL, path)
}

// dashboardBaseURLFromIngresses returns the base URL (scheme and host) of the first ingress
// that routes to the rollout-dashboard service, or empty string if there is none.
func dashboardBaseURLFromIngresses(ingresses []networkingv1.Ingress) string {
	for i := range ingresses {
		ingress := &ingresses[i]

		scheme := schemeHTTPS
		if len(ingress.Spec.TLS) == 0 {
			scheme = schemeHTTP
		}

		// Check default backend first
		if ingress.Spec.DefaultBackend != nil && ingress.Spec.DefaultBackend.Service != nil {
			if ingress.Spec.DefaultBackend.Service.Name == rolloutDashboardServiceName {
				// For default backend, we need at least one rule with a host
				// If no rules, we can't construct a URL
				if len(ingress.Spec.Rules) > 0 && ingress.Spec.Rules[0].Host != "" {
					return fmt.Sprintf("%s://%s", scheme, ingress.Spec.Rules[0].Host)
				}
			}
		}

		// Check rules and paths
		for _, rule := range ingress.Spec.Rules {
			if rule.Host == "" {
				continue
			}

			// Check if any path in this rule points to rollout-dashboard service
			for _, path := range rule.HTTP.Paths {
				if path.Backend.Service != nil && path.Backend.Service.Name == rolloutDashboardServiceName {
					// Note: We ignore the ingress path and use our own path instead
					return fmt.Sprintf("%s://%s", scheme, rule.Host)
				}
			}
		}
	}
	return ""
}

// dashboardBaseURLFromHTTPRoutes returns the base URL (scheme and host) of the first HTTPRoute
// that routes to the rollout-dashboard service, or empty string if there is none.
func (r *GitHubEnvironmentReconciler) dashboardBaseURLFromHTTPRoutes(ctx context.Context, controllerNamespace string, httpRoutes []gatewayv1.HTTPRoute) string {
	for i := range httpRoutes {
		httpRoute := &httpRoutes[i]

		// Check if any rule references rollout-dashboard service
		for _, rule := range httpRoute.Spec.Rules {
			for _, backendRef := range rule.BackendRefs {
				if !isDashboardBackendRef(backendRef.BackendObjectReference, controllerNamespace) {
					continue
				}

				// Found HTTPRoute pointing to rollout-dashboard
				if baseURL := r.httpRouteBaseURL(ctx, controllerNamespace, httpRoute); baseURL != "" {
					return baseURL
				}
			}
		}
	}
	return ""
}

// isDashboardBackendRef reports whether backendRef points to the rollout-dashboard service
// in the controller's namespace.
func isDashboardBackendRef(backendRef gatewayv1.BackendObjectReference, controllerNamespace string) bool {
	// Default to Service kind if not specified
	kind := gatewayv1.Kind("Service")
	if backendRef.Kind != nil {
		kind = *backendRef.Kind
	}
	if kind != gatewayv1.Kind("Service") {
		return false
	}

	// Check namespace - default to HTTPRoute's namespace if not specified
	backendNamespace := controllerNamespace
	if backendRef.Namespace != nil {
		backendNamespace = string(*backendRef.Namespace)
	}

	// Only check if backend is in the same namespace as the service
	return backendNamespace == controllerNamespace && backendRef.Name == gatewayv1.ObjectName(rolloutDashboardServiceName)
}

// httpRouteBaseURL returns the base URL (scheme and host) for an HTTPRoute, using its first
// hostname and the protocol of the Gateway listener it is attached to. Returns empty string
// if either cannot be determined.
func (r *GitHubEnvironmentReconciler) httpRouteBaseURL(ctx context.Context, controllerNamespace string, httpRoute *gatewayv1.HTTPRoute) string {
	// Get hostname from HTTPRoute spec, not from Gateway (which may have wildcards)
	if len(httpRoute.Spec.Hostnames) == 0 {
		return ""
	}
	hostname := string(httpRoute.Spec.Hostnames[0])

	// Get the Gateway to determine protocol (HTTP vs HTTPS)
	if len(httpRoute.Spec.ParentRefs) == 0 {
		return ""
	}

	parentRef := httpRoute.Spec.ParentRefs[0]
	gatewayName := string(parentRef.Name)
	gatewayNamespace := controllerNamespace
	if parentRef.Namespace != nil {
		gatewayNamespace = string(*parentRef.Namespace)
	}

	gateway := &gatewayv1.Gateway{}
	if err := r.Get(ctx, types.NamespacedName{
		Name:      gatewayName,
		Namespace: gatewayNamespace,
	}, gateway); err != nil {
		return ""
	}

	targetListener := findGatewayListener(gateway, parentRef.SectionName, hostname)
	if targetListener == nil {
		return ""
	}

	scheme := schemeHTTPS
	if targetListener.Protocol == gatewayv1.HTTPProtocolType {
		scheme = schemeHTTP
	}
	return fmt.Sprintf("%s://%s", scheme, hostname)
}

// findGatewayListener finds the Gateway listener that serves hostname.
// If sectionName is set, the listener with that name is used.
// Otherwise the listener is matched by hostname, falling back to the first listener.
func findGatewayListener(gateway *gatewayv1.Gateway, sectionName *gatewayv1.SectionName, hostname string) *gatewayv1.Listener {
	if sectionName != nil {
		// Match by listener name
		listenerName := string(*sectionName)
		for i := range gateway.Spec.Listeners {
			if string(gateway.Spec.Listeners[i].Name) == listenerName {
				return &gateway.Spec.Listeners[i]
			}
		}
		return nil
	}

	// Match listener by hostname
	for i := range gateway.Spec.Listeners {
		if gateway.Spec.Listeners[i].Hostname != nil {
			// Check if listener hostname matches or is a wildcard that covers our hostname
			listenerHostname := string(*gateway.Spec.Listeners[i].Hostname)
			if listenerHostname == hostname || listenerHostname == "*" ||
				(strings.HasPrefix(listenerHostname, "*.") && strings.HasSuffix(hostname, "."+listenerHostname[2:])) {
				return &gateway.Spec.Listeners[i]
			}
		}
	}
	// If no match found, use first listener as fallback
	if len(gateway.Spec.Listeners) > 0 {
		return &gateway.Spec.Listeners[0]
	}
	return nil
}

// extractDeploymentPayload extracts the deployment payload from a GitHub deployment
func (r *GitHubEnvironmentReconciler) extractDeploymentPayload(dep *github.Deployment) *deploymentPayload {
	if len(dep.Payload) == 0 {
		return nil
	}

	// Try to decode payload - GitHub API may return it as base64-encoded string or JSON object
	var payloadBytes []byte

	// First try as base64-encoded string
	var payloadStr string
	if err := json.Unmarshal(dep.Payload, &payloadStr); err == nil {
		// Decode base64
		if decoded, err := base64.StdEncoding.DecodeString(payloadStr); err == nil {
			payloadBytes = decoded
		} else {
			// Not base64, use string as-is
			payloadBytes = []byte(payloadStr)
		}
	} else {
		// Not a string, use payload directly
		payloadBytes = dep.Payload
	}

	// Skip empty objects
	if string(payloadBytes) == "{}" || string(payloadBytes) == "null" {
		return nil
	}

	var payload deploymentPayload
	if err := json.Unmarshal(payloadBytes, &payload); err != nil {
		return nil
	}
	// Ensure payload has required fields
	if payload.ID == "" || payload.Version == nil {
		return nil
	}
	// Deployments written before sites existed continue as site "default", wave 1.
	if payload.Site == "" {
		payload.Site = DefaultSiteName
	}
	if payload.Wave == 0 {
		payload.Wave = 1
	}
	return &payload
}

// extractDeploymentKey extracts the deployment key from a GitHub deployment's payload and environment
func (r *GitHubEnvironmentReconciler) extractDeploymentKey(dep *github.Deployment) *deploymentKey {
	if dep.Environment == nil {
		return nil
	}

	payload := r.extractDeploymentPayload(dep)
	if payload == nil {
		return nil
	}

	// Get ID from payload
	key := &deploymentKey{
		ID:          payload.ID,
		Environment: *dep.Environment,
		Site:        payload.Site,
	}
	if payload.Owner != nil {
		key.Owner = *payload.Owner
	}
	return key
}

// syncDeploymentHistory ensures a GitHub deployment exists for each rollout history entry
// and posts a DeploymentStatus matching each entry's bake status. It returns a map of version -> deployment info
// for versions currently in history.
// findOwnDeployment returns this site's deployment of one history entry, or nil.
// It pages through every deployment of the revision in the environment: other
// sites deploy the same revision, so the one looked for can be on any page, and
// missing it would create a duplicate.
func (r *GitHubEnvironmentReconciler) findOwnDeployment(ctx context.Context, gh deploymentsAPI, owner, repo, ref, task, formattedEnv, historyID, site string, self deploymentOwner) (*github.Deployment, error) {
	opts := &github.DeploymentsListOptions{
		Ref:         ref,
		Task:        task,
		Environment: formattedEnv,
		ListOptions: github.ListOptions{PerPage: deploymentsPerPage},
	}
	for {
		deployments, resp, err := gh.ListDeployments(ctx, owner, repo, opts)
		if err != nil {
			return nil, fmt.Errorf("failed to list deployments for ref %s: %w", ref, err)
		}
		for _, d := range deployments {
			if d.ID == nil {
				continue
			}
			// Try to extract key from list response first (faster). A readable
			// payload decides the match; a non-matching one is never refetched.
			existingKey := r.extractDeploymentKey(d)
			if existingKey == nil {
				// Only when the list item's payload is unreadable, fetch it
				// individually to get the full payload.
				full, _, err := gh.GetDeployment(ctx, owner, repo, *d.ID)
				if err != nil {
					continue
				}
				d, existingKey = full, r.extractDeploymentKey(full)
			}
			if existingKey != nil && existingKey.ID == historyID && existingKey.Site == site && ownerMatches(existingKey.Owner, self) {
				return d, nil
			}
		}
		if resp == nil || resp.NextPage == 0 {
			return nil, nil
		}
		opts.Page = resp.NextPage
	}
}

func (r *GitHubEnvironmentReconciler) syncDeploymentHistory(ctx context.Context, gh deploymentsAPI, environment *kuberikv1alpha1.Environment, rollout *kuberikrolloutv1alpha1.Rollout) error {
	owner, repo, err := parseProject(environment.Spec.Backend.Project)
	if err != nil {
		return err
	}

	// Ensure deployment name has kuberik prefix for GitHub
	deploymentName := ensureKuberikPrefix(environment.Spec.Name)
	formattedEnv := formatDeploymentEnvironment(deploymentName, environment.Spec.Environment)
	task := formatDeploymentTask(deploymentName)
	site := r.effectiveSite(environment)
	self, err := r.selfOwner(ctx, environment)
	if err != nil {
		return err
	}

	// Map deployments by ID + environment from payload
	// We'll query deployments per history entry using ref + environment for more targeted queries
	keyToDeployment := make(map[deploymentKey]*github.Deployment)

	// Iterate history from oldest to newest so states evolve in order
	for i := len(rollout.Status.History) - 1; i >= 0; i-- {
		h := rollout.Status.History[i]
		if h.Version.Revision == nil || *h.Version.Revision == "" {
			continue
		}
		ref := *h.Version.Revision

		// Skip entries without an ID as we need it for unique mapping
		if h.ID == nil {
			continue
		}
		historyID := fmt.Sprintf("%d", *h.ID)

		// Create key for this history entry using ID + formatted environment
		key := deploymentKey{
			ID:          historyID,
			Environment: formattedEnv,
			Site:        site,
		}

		// Check if we already found this deployment in a previous iteration
		dep := keyToDeployment[key]

		// If not found, query deployments for this specific ref + environment + task
		// Using task (deployment name) helps differentiate different service deployments
		if dep == nil {
			dep, err = r.findOwnDeployment(ctx, gh, owner, repo, ref, task, formattedEnv, historyID, site, self)
			if err != nil {
				return err
			}
			if dep != nil {
				keyToDeployment[key] = dep
			}
		}

		if dep == nil {
			// Create missing deployment for this history entry
			// Only store immutable data in payload: ID, site, wave and version
			// Status and other mutable fields come from GitHub deployment statuses
			payload := deploymentPayload{
				ID:      historyID,
				Version: h.Version.DeepCopy(),
			}
			r.stampPayload(&payload, environment, site, self)

			payloadJSON, err := json.Marshal(payload)
			if err != nil {
				return fmt.Errorf("failed to marshal deployment payload: %w", err)
			}

			req := &github.DeploymentRequest{
				Ref:                   &ref,
				Task:                  &task,
				Environment:           &formattedEnv,
				Description:           h.Message,
				ProductionEnvironment: github.Bool(canonicalEnv(environment.Spec.Environment) == productionEnvironment),
				AutoMerge:             github.Bool(false),
				Payload:               payloadJSON,
				RequiredContexts:      k8sptr.To([]string{}),
			}
			created, _, err := gh.CreateDeployment(ctx, owner, repo, req)
			if err != nil {
				return fmt.Errorf("failed to create GitHub deployment: %w", err)
			}
			reconcileCacheFrom(ctx).invalidateList(listCacheKey(task, formattedEnv))
			dep = created
			keyToDeployment[key] = dep
		}

		// Determine desired GH status for this history entry
		ghState, statusPrefix := mapBakeToGitHubState(h.BakeStatus)
		// Format description with status prefix: "Status: message"
		// Use the rollout's BakeStatusMessage if available, otherwise use just the status prefix
		var message string
		if h.BakeStatusMessage != nil && *h.BakeStatusMessage != "" {
			message = fmt.Sprintf("%s: %s", statusPrefix, *h.BakeStatusMessage)
		} else {
			message = statusPrefix
		}
		// Truncate to 140 chars if needed (GitHub limit)
		ghDesc := message
		if len(ghDesc) > 140 {
			ghDesc = ghDesc[:140]
		}

		// Check all statuses to see if we've already created this exact status
		// This prevents duplicate statuses like: pending -> success -> pending
		statuses, err := r.fetchAllDeploymentStatuses(ctx, gh, owner, repo, dep.GetID())
		statusExists := err == nil && statusAlreadyPosted(statuses, ghState, ghDesc)
		if !statusExists {
			if err := r.createDeploymentStatus(ctx, gh, environment, dep.GetID(), ghState, ghDesc); err != nil {
				return err
			}
		}
	}

	return nil
}

// statusAlreadyPosted reports whether the exact state+description exists among the
// statuses (newest first). A Deregistered marker as the effective newest status means the site
// is registering again, so the de-dup must not apply.
func statusAlreadyPosted(statuses []*github.DeploymentStatus, state, desc string) bool {
	if len(statuses) == 0 || isDeregistered(statuses) {
		return false
	}
	for _, status := range statuses {
		if status.State != nil && *status.State == state && status.Description != nil && *status.Description == desc {
			return true
		}
	}
	return false
}

// mapBakeToGitHubState maps bake status/message to GitHub DeploymentStatus state and description prefix
// Returns the GitHub state and a user-friendly status prefix for the description
func mapBakeToGitHubState(bakeStatus *string) (string, string) {
	var status string
	if bakeStatus != nil {
		status = *bakeStatus
	}

	var ghState string
	var statusPrefix string
	switch status {
	case kuberikrolloutv1alpha1.BakeStatusSucceeded:
		ghState = githubStateSuccess
		statusPrefix = statusPrefixBakeSucceeded
	case kuberikrolloutv1alpha1.BakeStatusFailed:
		ghState = githubStateFailure
		statusPrefix = statusPrefixBakeFailed
	case kuberikrolloutv1alpha1.BakeStatusInProgress:
		ghState = githubStateInProgress
		statusPrefix = statusPrefixBaking
	case kuberikrolloutv1alpha1.BakeStatusDeploying:
		ghState = githubStateInProgress
		statusPrefix = statusPrefixDeploying
	case kuberikrolloutv1alpha1.BakeStatusCancelled:
		ghState = githubStateInactive
		statusPrefix = statusPrefixBakeCancelled
	default:
		ghState = githubStatePending
		statusPrefix = statusPrefixDeploying
	}

	return ghState, statusPrefix
}

// extractBakeStatusFromDescription extracts bake status from GitHub status description
// The description format is: "Status: message" or just "Status"
// It parses the status prefix to reliably determine the bake status
func extractBakeStatusFromDescription(description string) (*string, *string) {
	if description == "" {
		return nil, nil
	}

	// Parse the description format: "Status: message" or just "Status"
	// Split by ":" to separate status prefix from message
	parts := strings.SplitN(description, ":", 2)
	statusPrefix := strings.TrimSpace(parts[0])

	var bakeStatus *string
	var message *string

	// Determine bake status from the status prefix
	switch statusPrefix {
	case statusPrefixBakeSucceeded:
		status := kuberikrolloutv1alpha1.BakeStatusSucceeded
		bakeStatus = &status
	case statusPrefixBakeFailed:
		status := kuberikrolloutv1alpha1.BakeStatusFailed
		bakeStatus = &status
	case statusPrefixBaking:
		status := kuberikrolloutv1alpha1.BakeStatusInProgress
		bakeStatus = &status
	case statusPrefixBakeCancelled:
		status := kuberikrolloutv1alpha1.BakeStatusCancelled
		bakeStatus = &status
	case statusPrefixDeploying:
		status := kuberikrolloutv1alpha1.BakeStatusDeploying
		bakeStatus = &status
	default:
		// If we don't recognize the prefix, return nil for status
		// This handles cases where GitHub sets automatic statuses
		bakeStatus = nil
	}

	// Extract message if present (part after ":")
	if len(parts) >= 2 {
		msg := strings.TrimSpace(parts[1])
		if msg != "" {
			// Truncate to 140 chars if needed
			if len(msg) > 140 {
				msg = msg[:140]
			}
			message = &msg
		}
	}

	return bakeStatus, message
}

// applyGitHubStatusToEntry applies GitHub deployment status to a DeploymentHistoryEntry
// It extracts bake status by inferring from the GitHub state and description
// It skips "inactive" statuses that don't appear to be from our controller (no meaningful description)
// since inactive statuses are often set by GitHub automatically
func applyGitHubStatusToEntry(entry *kuberikrolloutv1alpha1.DeploymentHistoryEntry, statuses []*github.DeploymentStatus) {
	if len(statuses) == 0 {
		return
	}
	// Statuses are ordered newest first
	// Look for the most recent status that appears to be from our controller
	// Skip "inactive" statuses that don't have meaningful descriptions, as they're often set automatically by GitHub
	for _, status := range statuses {
		if status.Description == nil || *status.Description == "" {
			continue
		}
		// Skip inactive statuses that don't appear to be from our controller
		// These are often set automatically by GitHub and don't contain our bake status information
		if status.State != nil && *status.State == githubStateInactive {
			// Only consider inactive statuses that have our status prefix
			if !strings.HasPrefix(*status.Description, statusPrefixBakeCancelled) {
				continue
			}
		}

		// Extract bake status and message from description
		bakeStatus, message := extractBakeStatusFromDescription(*status.Description)
		if bakeStatus != nil {
			entry.BakeStatus = bakeStatus
			if message != nil {
				entry.BakeStatusMessage = message
			}
			return // Found a valid status, stop looking
		}
	}
}

// buildHistoryFromDeployments builds history entries from GitHub deployments
// If rolloutHistoryOrder is provided, process deployments in that order to ensure all entries get their statuses
func (r *GitHubEnvironmentReconciler) buildHistoryFromDeployments(ctx context.Context, ghClient deploymentsAPI, owner, repo string, deployments []*github.Deployment, rolloutHistoryIDs map[int64]bool, rolloutHistoryOrder []int64, envDeploymentStatuses map[string]map[string]string, envName string) []kuberikrolloutv1alpha1.DeploymentHistoryEntry {
	historyEntries := make([]kuberikrolloutv1alpha1.DeploymentHistoryEntry, 0)
	seenIDs := make(map[int64]bool) // Avoid duplicates

	// Build a map of deployment ID -> deployment for quick lookup
	deploymentMap := make(map[int64]*github.Deployment)
	for _, d := range deployments {
		payload := r.extractDeploymentPayload(d)
		if payload == nil || payload.ID == "" || payload.Version == nil || payload.Version.Revision == nil || *payload.Version.Revision == "" {
			continue
		}
		entryID, err := strconv.ParseInt(payload.ID, 10, 64)
		if err != nil {
			continue
		}
		if len(rolloutHistoryIDs) > 0 && !rolloutHistoryIDs[entryID] {
			continue
		}
		deploymentMap[entryID] = d
	}

	// Process deployments in rollout history order if provided, otherwise process all from map
	processOrder := rolloutHistoryOrder
	if len(processOrder) == 0 {
		// If no order specified, process all deployments from the map
		processOrder = make([]int64, 0, len(deploymentMap))
		for entryID := range deploymentMap {
			processOrder = append(processOrder, entryID)
		}
	}

	for _, entryID := range processOrder {
		d, exists := deploymentMap[entryID]
		if !exists || seenIDs[entryID] {
			continue
		}
		// Process this deployment
		if entry := r.processDeploymentForHistory(ctx, ghClient, owner, repo, d, entryID, envDeploymentStatuses, envName); entry != nil {
			historyEntries = append(historyEntries, *entry)
			seenIDs[entryID] = true
		}
	}

	return historyEntries
}

// processDeploymentForHistory processes a single deployment and returns a DeploymentHistoryEntry
// It fetches the deployment status from GitHub and applies it to the entry
func (r *GitHubEnvironmentReconciler) processDeploymentForHistory(ctx context.Context, ghClient deploymentsAPI, owner, repo string, d *github.Deployment, entryID int64, envDeploymentStatuses map[string]map[string]string, envName string) *kuberikrolloutv1alpha1.DeploymentHistoryEntry {
	payload := r.extractDeploymentPayload(d)
	if payload == nil || payload.Version == nil || payload.Version.Revision == nil || *payload.Version.Revision == "" {
		return nil
	}

	// Build DeploymentHistoryEntry from payload (immutable data) + GitHub status (mutable data)
	entry := kuberikrolloutv1alpha1.DeploymentHistoryEntry{
		ID:        &entryID,
		Version:   *payload.Version.DeepCopy(),
		Timestamp: metav1.Now(), // Default to now, could be improved with deployment.created_at
	}

	// Get the latest deployment status from GitHub to get bake status
	// This is the source of truth for deployment status
	var statuses []*github.DeploymentStatus
	if d.ID != nil {
		var err error
		statuses, err = r.fetchAllDeploymentStatuses(ctx, ghClient, owner, repo, d.GetID())
		if err != nil {
			// Log error but continue - we'll add entry without status if fetch fails
			// This ensures we don't skip deployments due to transient errors
			log.FromContext(ctx).Error(err, "Failed to list deployment statuses for deployment", "deploymentID", *d.ID)
		}
	}

	// Always apply statuses if we have them
	if len(statuses) > 0 {
		applyGitHubStatusToEntry(&entry, statuses)
		// Also track GitHub deployment status for this version (for environments without rollouts)
		if envDeploymentStatuses != nil && d.Ref != nil && *d.Ref != "" && statuses[0].State != nil {
			if envDeploymentStatuses[envName] == nil {
				envDeploymentStatuses[envName] = make(map[string]string)
			}
			envDeploymentStatuses[envName][*d.Ref] = *statuses[0].State
		}
	}
	// Note: Even if status fetch fails or returns empty, we still add the entry (without bakeStatus)

	return &entry
}

// fetchAllDeploymentStatuses fetches all deployment statuses with pagination
// entryID and envName are optional parameters used for logging errors
func (r *GitHubEnvironmentReconciler) fetchAllDeploymentStatuses(ctx context.Context, ghClient deploymentsAPI, owner, repo string, deploymentID int64) ([]*github.DeploymentStatus, error) {
	cache := reconcileCacheFrom(ctx)
	if cached, ok := cache.get(deploymentID); ok {
		return cached, nil
	}
	allStatuses := make([]*github.DeploymentStatus, 0)
	statusOpts := &github.ListOptions{PerPage: 100}
	for {
		pageStatuses, resp, err := ghClient.ListDeploymentStatuses(ctx, owner, repo, deploymentID, statusOpts)
		if err != nil {
			return allStatuses, err
		}
		allStatuses = append(allStatuses, pageStatuses...)
		if resp.NextPage == 0 {
			break
		}
		statusOpts.Page = resp.NextPage
	}
	cache.put(deploymentID, allStatuses)
	return allStatuses, nil
}

// applyRolloutGateDesiredState applies the desired state to a RolloutGate based on the Deployment spec.
// This function sets all fields that should be managed by this controller, whether creating or updating.
func (r *GitHubEnvironmentReconciler) applyRolloutGateDesiredState(rolloutGate *kuberikrolloutv1alpha1.RolloutGate, deployment *kuberikv1alpha1.Environment) error {
	// Set annotations
	prettyName := "Previous environment not ready yet"
	description := "This gate is passing only for those versions that have been successfully deployed to the previous environment tier (dev, test, staging, prod) or the previous wave."

	if rolloutGate.Annotations == nil {
		rolloutGate.Annotations = make(map[string]string)
	}
	rolloutGate.Annotations["gate.kuberik.com/pretty-name"] = prettyName
	rolloutGate.Annotations["gate.kuberik.com/description"] = description

	// Set spec
	rolloutGate.Spec.RolloutRef = &deployment.Spec.RolloutRef

	// Set owner reference
	if err := ctrl.SetControllerReference(deployment, rolloutGate, r.Scheme); err != nil {
		return fmt.Errorf("failed to set owner reference: %w", err)
	}

	return nil
}

// createOrUpdateRolloutGate creates or updates the RolloutGate based on the Environment spec
func (r *GitHubEnvironmentReconciler) createOrUpdateRolloutGate(ctx context.Context, environment *kuberikv1alpha1.Environment) error {
	// List all RolloutGates in the namespace to find one owned by this Environment
	rolloutGateList := &kuberikrolloutv1alpha1.RolloutGateList{}
	if err := r.List(ctx, rolloutGateList, client.InNamespace(environment.Namespace)); err != nil {
		return fmt.Errorf("failed to list RolloutGates: %w", err)
	}

	// Find existing RolloutGate owned by this Environment
	existingRolloutGate := findOwnedRolloutGate(rolloutGateList.Items, environment)

	if existingRolloutGate == nil {
		// RolloutGate doesn't exist, create it
		rolloutGate := &kuberikrolloutv1alpha1.RolloutGate{
			ObjectMeta: metav1.ObjectMeta{
				GenerateName: "ghd-",
				Namespace:    environment.Namespace,
			},
		}

		// Apply desired state
		if err := r.applyRolloutGateDesiredState(rolloutGate, environment); err != nil {
			return err
		}

		if err := r.Create(ctx, rolloutGate); err != nil {
			return fmt.Errorf("failed to create RolloutGate: %w", err)
		}
		existingRolloutGate = rolloutGate
	} else {
		// RolloutGate exists, apply desired state and update if needed
		// Store original state for comparison
		originalAnnotations := make(map[string]string)
		if existingRolloutGate.Annotations != nil {
			for k, v := range existingRolloutGate.Annotations {
				originalAnnotations[k] = v
			}
		}
		var originalRolloutRef *corev1.LocalObjectReference
		if existingRolloutGate.Spec.RolloutRef != nil {
			originalRolloutRef = &corev1.LocalObjectReference{
				Name: existingRolloutGate.Spec.RolloutRef.Name,
			}
		}
		originalOwnerRefs := make([]metav1.OwnerReference, len(existingRolloutGate.OwnerReferences))
		copy(originalOwnerRefs, existingRolloutGate.OwnerReferences)

		// Apply desired state
		if err := r.applyRolloutGateDesiredState(existingRolloutGate, environment); err != nil {
			return err
		}

		// Check if update is needed by comparing current state with original
		needsUpdate := false

		// Check annotations
		if len(originalAnnotations) != len(existingRolloutGate.Annotations) {
			needsUpdate = true
		} else {
			for k, v := range existingRolloutGate.Annotations {
				if originalAnnotations[k] != v {
					needsUpdate = true
					break
				}
			}
		}

		// Check RolloutRef
		if originalRolloutRef == nil || existingRolloutGate.Spec.RolloutRef == nil {
			if originalRolloutRef != existingRolloutGate.Spec.RolloutRef {
				needsUpdate = true
			}
		} else if originalRolloutRef.Name != existingRolloutGate.Spec.RolloutRef.Name {
			needsUpdate = true
		}

		// Check owner references (SetControllerReference may have modified them)
		if len(originalOwnerRefs) != len(existingRolloutGate.OwnerReferences) {
			needsUpdate = true
		} else {
			for i, ref := range existingRolloutGate.OwnerReferences {
				if i >= len(originalOwnerRefs) || ref.UID != originalOwnerRefs[i].UID {
					needsUpdate = true
					break
				}
			}
		}

		if needsUpdate {
			if err := r.Update(ctx, existingRolloutGate); err != nil {
				return fmt.Errorf("failed to update RolloutGate: %w", err)
			}
		}
	}

	// Update the RolloutGateRef in Environment status
	rolloutGateRef := &corev1.LocalObjectReference{Name: existingRolloutGate.Name}
	if environment.Status.RolloutGateRef == nil || environment.Status.RolloutGateRef.Name != rolloutGateRef.Name {
		environment.Status.RolloutGateRef = rolloutGateRef
		return r.Status().Update(ctx, environment)
	}

	return nil
}

// findOwnedRolloutGate returns the RolloutGate owned by the given Environment, or nil if there is none
func findOwnedRolloutGate(gates []kuberikrolloutv1alpha1.RolloutGate, environment *kuberikv1alpha1.Environment) *kuberikrolloutv1alpha1.RolloutGate {
	for i := range gates {
		gate := &gates[i]
		for _, ownerRef := range gate.OwnerReferences {
			if ownerRef.Kind == "Environment" &&
				ownerRef.APIVersion == kuberikv1alpha1.GroupVersion.String() &&
				ownerRef.Name == environment.Name {
				// If UID is set, it must match; otherwise match by name and kind only
				if ownerRef.UID == "" || ownerRef.UID == environment.UID {
					return gate
				}
			}
		}
	}
	return nil
}

// environmentInfo holds information about an environment's deployment
type environmentInfo struct {
	EnvironmentURL string
}

// environmentGraphData holds the data about every environment tier of one app
type environmentGraphData struct {
	relevantEnvironments map[string]bool
	relevantVersions     map[string]bool
	envDeployments       map[string][]*github.Deployment
	// envHistory maps environment name -> history entries from that environment's rollout
	envHistory map[string][]kuberikrolloutv1alpha1.DeploymentHistoryEntry
	// envDeploymentStatuses maps environment name -> version -> GitHub deployment status ("success", "failure", etc.)
	envDeploymentStatuses map[string]map[string]string
	environmentInfos      map[string]environmentInfo
}

// buildEnvironmentGraph discovers all environment tiers of the app and reads their history.
// Environment names are canonical tiers (see wave.Canonical): aliases are one environment.
//
//nolint:gocyclo // Core graph logic, deliberately left unchanged by the lint cleanup; split it up in its own change.
func (r *GitHubEnvironmentReconciler) buildEnvironmentGraph(ctx context.Context, environment *kuberikv1alpha1.Environment, ghClient deploymentsAPI) (*environmentGraphData, error) {
	owner, repo, err := parseProject(environment.Spec.Backend.Project)
	if err != nil {
		return nil, err
	}

	// Ensure deployment name has kuberik prefix for GitHub
	deploymentName := ensureKuberikPrefix(environment.Spec.Name)

	// Relevant environments are every tier of this app, keyed by canonical tier name
	relevantEnvironments := make(map[string]bool)
	currentEnv, _ := wave.Canonical(environment.Spec.Environment)
	relevantEnvironments[currentEnv] = true

	// Query all deployments with the same task to discover all environments
	task := formatDeploymentTask(deploymentName)
	allDeployments, _, err := ghClient.ListDeployments(ctx, owner, repo, &github.DeploymentsListOptions{
		Task: task,
		ListOptions: github.ListOptions{
			PerPage: 100,
		},
	})
	if err != nil {
		return nil, fmt.Errorf("failed to list all deployments: %w", err)
	}

	// Group deployments by environment and extract environment names
	envDeployments := make(map[string][]*github.Deployment) // environment -> deployments
	for _, d := range allDeployments {
		if d.Environment == nil {
			continue
		}
		// Extract environment name from formatted environment (e.g., "kuberik-deployment/environment" -> "environment")
		env := *d.Environment
		// The environment format is "deploymentName/environment", so split and take the last part
		envParts := strings.Split(env, "/")
		if len(envParts) > 0 {
			envName, _ := wave.Canonical(envParts[len(envParts)-1])
			envDeployments[envName] = append(envDeployments[envName], d)
		}
	}

	// Also discover environments from Environment resources (not just GitHub deployments)
	// This ensures we find related environments even if they don't have GitHub deployments yet
	environmentList := &kuberikv1alpha1.EnvironmentList{}
	if err := r.List(ctx, environmentList, client.InNamespace(environment.Namespace)); err == nil {
		for i := range environmentList.Items {
			env := &environmentList.Items[i]
			// Match by deployment name
			if env.Spec.Name != environment.Spec.Name {
				continue
			}
			if env.Spec.Environment == "" {
				continue
			}
			envName, _ := wave.Canonical(env.Spec.Environment)

			// Add to discovered environments
			if envDeployments[envName] == nil {
				envDeployments[envName] = []*github.Deployment{}
			}
		}
	}

	// Rollout history IDs are per-cluster sequences: never merge sites in the
	// displayed history. Each environment shows one site (see displayDeployments).
	ownSites := r.ownSitesByEnv(environment, environmentList)
	for envName, deps := range envDeployments {
		envDeployments[envName] = r.displayDeployments(ctx, ghClient, owner, repo, envName, deps, ownSites)
	}

	for envName := range envDeployments {
		relevantEnvironments[envName] = true
	}

	// Track environment info (environment URL) for all environments
	environmentInfos := make(map[string]environmentInfo)

	// First, update environment infos from GitHub deployments
	for envName, deployments := range envDeployments {
		if len(deployments) == 0 {
			continue
		}

		// Track the latest environment URL (first deployment in list is latest)
		latestDeployment := deployments[0]
		envInfo := environmentInfo{}

		// Extract environment URL from the latest deployment's statuses
		statuses, err := r.fetchAllDeploymentStatuses(ctx, ghClient, owner, repo, latestDeployment.GetID())
		if err == nil && len(statuses) > 0 {
			// Statuses are ordered newest first, so the first one has the latest environment URL
			if statuses[0].EnvironmentURL != nil && *statuses[0].EnvironmentURL != "" {
				envInfo.EnvironmentURL = *statuses[0].EnvironmentURL
			}
		}

		environmentInfos[envName] = envInfo
	}

	// Also add environment infos for environments discovered from Environment resources (without GitHub deployments)
	// Reuse environmentList from above
	for i := range environmentList.Items {
		env := &environmentList.Items[i]
		if env.Spec.Name != environment.Spec.Name || env.Spec.Environment == "" {
			continue
		}
		envName, _ := wave.Canonical(env.Spec.Environment)

		// Only add if not already set from GitHub deployments and if it's a relevant environment
		if _, exists := environmentInfos[envName]; !exists && relevantEnvironments[envName] {
			environmentInfos[envName] = environmentInfo{}
		}
	}

	// Now fetch history from GitHub deployments for all relevant environments (current and related)
	// We use GitHub deployments as the source of truth. If an environment doesn't have
	// deployments in GitHub, we won't show it in status unless it's the current environment with rollout history

	envHistory := make(map[string][]kuberikrolloutv1alpha1.DeploymentHistoryEntry)

	for envName := range environmentInfos {
		var history []kuberikrolloutv1alpha1.DeploymentHistoryEntry

		// Rely on ListDeployments results which are refreshed above
		if deployments, ok := envDeployments[envName]; ok {
			// We need to resolve rollout history IDs for other environments too if possible,
			// but here we just rely on what's in the deployment payload
			history = r.buildHistoryFromDeployments(ctx, ghClient, owner, repo, deployments, nil, nil, nil, envName)
		}

		if len(history) > 0 {
			sortHistoryEntriesDescending(history)
			envHistory[envName] = history
		}
	}
	environmentList = &kuberikv1alpha1.EnvironmentList{}
	if err := r.List(ctx, environmentList, client.InNamespace(environment.Namespace)); err == nil {
		for i := range environmentList.Items {
			env := &environmentList.Items[i]
			// Check if this environment matches one of our discovered environments
			if env.Spec.Environment == "" || env.Spec.Name != environment.Spec.Name {
				continue
			}
			// An Environment that does not own its site must not post anything.
			if env.Name != environment.Name && isDuplicateSite(env) {
				continue
			}
			envName, _ := wave.Canonical(env.Spec.Environment)
			if !relevantEnvironments[envName] {
				continue
			}
			// Live ownership check: a stored condition may be stale, and a
			// sibling must never post for a site another cluster owns.
			if env.Name != environment.Name {
				sibSelf, err := r.selfOwner(ctx, env)
				if err != nil {
					continue
				}
				sibConflict, err := r.findSiteConflict(ctx, ghClient, owner, repo, ensureKuberikPrefix(env.Spec.Name), env.Spec.Environment, r.effectiveSite(env), sibSelf)
				if err != nil || sibConflict != nil {
					continue
				}
			}

			// Always sync this environment's history to ensure GitHub deployments and statuses
			// are up to date with the latest rollout status. This ensures we get the latest bake status.
			// This applies to both current and related environments - all are synced the same way.
			// Get the rollout for this environment
			rollout, err := r.getReferencedRollout(ctx, env)
			if err != nil {
				continue
			}

			// Sync deployment history to ensure GitHub deployments and statuses match rollout
			// This updates GitHub deployment statuses when rollout bake status changes
			err = r.syncDeploymentHistory(ctx, ghClient, env, rollout)
			if err != nil {
				continue
			}

			// Re-fetch deployments after syncing to get the latest status
			// Fetch all pages to ensure we get all deployments (not just the first page)
			allDeploymentsForEnv, err := r.listTierDeployments(ctx, ghClient, owner, repo, formatDeploymentTask(deploymentName), deploymentName, envName)
			if err != nil {
				allDeploymentsForEnv = nil
			}
			allDeploymentsForEnv = r.displayDeployments(ctx, ghClient, owner, repo, envName, allDeploymentsForEnv, ownSites)
			envDeployments[envName] = allDeploymentsForEnv

			if len(allDeploymentsForEnv) == 0 {
				// No deployments after sync - skip this environment
				continue
			}

			// Extract history from GitHub deployment payloads and get latest status
			// For environments with Environment resources, only include entries that are in the rollout's current history
			// Get rollout history IDs to filter (only for environments with Environment resources)
			// This ensures we only include history entries that are in the rollout's current history
			rolloutHistoryIDs := make(map[int64]bool)
			rolloutHistoryOrder := make([]int64, 0) // Track order of history IDs
			if rollout != nil {
				for _, h := range rollout.Status.History {
					if h.ID != nil {
						rolloutHistoryIDs[*h.ID] = true
						rolloutHistoryOrder = append(rolloutHistoryOrder, *h.ID)
					}
				}
			}

			historyEntries := r.buildHistoryFromDeployments(ctx, ghClient, owner, repo, allDeploymentsForEnv, rolloutHistoryIDs, rolloutHistoryOrder, nil, envName)
			if len(historyEntries) > 0 {
				envHistory[envName] = historyEntries
			}
		}
	}

	// Track deployment statuses from GitHub for environments without Environment resources
	envDeploymentStatuses := make(map[string]map[string]string) // environment -> version -> status

	// For environments without Environment resources, extract history from GitHub deployment payloads
	// Also process environments that have GitHub deployments but weren't processed above
	for envName, deployments := range envDeployments {
		// Skip if we already have history from Environment resource
		if _, exists := envHistory[envName]; exists {
			continue
		}
		// Only process relevant environments
		if !relevantEnvironments[envName] {
			continue
		}

		// Skip if no deployments
		if len(deployments) == 0 {
			continue
		}

		// Collect history entries from deployment payloads + GitHub statuses
		// For environments without Environment resources, don't filter by rollout history IDs
		historyEntries := r.buildHistoryFromDeployments(ctx, ghClient, owner, repo, deployments, nil, nil, envDeploymentStatuses, envName)
		if len(historyEntries) > 0 {
			envHistory[envName] = historyEntries
		}
	}

	// Build set of relevant versions: versions that appear in any relevant environment's history
	relevantVersions := make(map[string]bool)
	for envName, history := range envHistory {
		if !relevantEnvironments[envName] {
			continue
		}
		for _, entry := range history {
			if entry.Version.Revision != nil && *entry.Version.Revision != "" {
				relevantVersions[*entry.Version.Revision] = true
			}
		}
	}

	return &environmentGraphData{
		relevantEnvironments:  relevantEnvironments,
		relevantVersions:      relevantVersions,
		envDeployments:        envDeployments,
		envHistory:            envHistory,
		envDeploymentStatuses: envDeploymentStatuses,
		environmentInfos:      environmentInfos,
	}, nil
}

// directlyConnected reports whether tier envName is the current Environment's tier
// or the nearest tier before or after it among the tiers present in infos.
func directlyConnected(current, envName string, infos map[string]environmentInfo) bool {
	cur, _ := wave.Canonical(current)
	if envName == cur {
		return true
	}
	rc, re := wave.Rank(cur), wave.Rank(envName)
	if rc < 0 || re < 0 {
		return false
	}
	lo, hi := min(rc, re), max(rc, re)
	for name := range infos {
		if r := wave.Rank(name); r > lo && r < hi {
			return false
		}
	}
	return true
}

// updateEnvironmentInfoWithHistory updates or adds an EnvironmentInfo entry to the list
// It ensures that history entries are sorted descending by ID
func updateEnvironmentInfoWithHistory(infos []kuberikv1alpha1.EnvironmentInfo, environment, environmentURL string, history []kuberikrolloutv1alpha1.DeploymentHistoryEntry) []kuberikv1alpha1.EnvironmentInfo {
	var historyCopy []kuberikrolloutv1alpha1.DeploymentHistoryEntry
	if history != nil {
		// Deep copy
		copiedHistory := make([]kuberikrolloutv1alpha1.DeploymentHistoryEntry, len(history))
		for i := range history {
			copiedHistory[i] = *history[i].DeepCopy()
		}

		// Sort descending by ID
		sortHistoryEntriesDescending(copiedHistory)

		// De-duplicate: keep only the first occurrence of each tag/revision
		// Since it's sorted descending by ID, the first occurrence is the latest one
		seen := make(map[string]bool)
		for _, entry := range copiedHistory {
			key := ""
			if entry.Version.Tag != "" {
				key = entry.Version.Tag
			} else if entry.Version.Revision != nil {
				key = *entry.Version.Revision
			}

			if key != "" {
				if seen[key] {
					continue
				}
				seen[key] = true
			}
			historyCopy = append(historyCopy, entry)
		}
	}

	// Find existing entry
	for i := range infos {
		if infos[i].Environment == environment {
			infos[i].EnvironmentURL = environmentURL
			if history != nil {
				infos[i].History = historyCopy
			}
			return infos
		}
	}

	// If not found, add new entry
	infos = append(infos, kuberikv1alpha1.EnvironmentInfo{
		Environment:    environment,
		EnvironmentURL: environmentURL,
		History:        historyCopy,
	})
	return infos
}

// historyEntriesEqual compares two DeploymentHistoryEntry slices for equality
// It compares entries by ID (which uniquely identifies a history entry) and all relevant fields
func historyEntriesEqual(a, b []kuberikrolloutv1alpha1.DeploymentHistoryEntry) bool {
	if len(a) != len(b) {
		return false
	}

	// Create maps for easier comparison: key is ID (or revision if ID is not available)
	aMap := historyEntriesByKey(a)
	bMap := historyEntriesByKey(b)

	if len(aMap) != len(bMap) {
		return false
	}

	// Compare entries by key (ID or revision)
	for key, aEntry := range aMap {
		bEntry, exists := bMap[key]
		if !exists {
			return false
		}
		if !historyEntryFieldsEqual(&aEntry, &bEntry) {
			return false
		}
	}

	return true
}

// historyEntriesByKey maps history entries by ID, or by revision if the ID is not available.
// Entries with neither are left out.
func historyEntriesByKey(entries []kuberikrolloutv1alpha1.DeploymentHistoryEntry) map[string]kuberikrolloutv1alpha1.DeploymentHistoryEntry {
	byKey := make(map[string]kuberikrolloutv1alpha1.DeploymentHistoryEntry)
	for _, entry := range entries {
		key := ""
		if entry.ID != nil {
			key = fmt.Sprintf("id:%d", *entry.ID)
		} else if entry.Version.Revision != nil {
			key = fmt.Sprintf("rev:%s", *entry.Version.Revision)
		}
		if key != "" {
			byKey[key] = entry
		}
	}
	return byKey
}

// historyEntryFieldsEqual compares all relevant fields of two history entries that can change
func historyEntryFieldsEqual(aEntry, bEntry *kuberikrolloutv1alpha1.DeploymentHistoryEntry) bool {
	// ID comparison
	if (aEntry.ID == nil) != (bEntry.ID == nil) {
		return false
	}
	if aEntry.ID != nil && bEntry.ID != nil && *aEntry.ID != *bEntry.ID {
		return false
	}
	// Bake status comparison
	if (aEntry.BakeStatus == nil) != (bEntry.BakeStatus == nil) {
		return false
	}
	if aEntry.BakeStatus != nil && bEntry.BakeStatus != nil && *aEntry.BakeStatus != *bEntry.BakeStatus {
		return false
	}
	// Bake status message comparison
	if (aEntry.BakeStatusMessage == nil) != (bEntry.BakeStatusMessage == nil) {
		return false
	}
	if aEntry.BakeStatusMessage != nil && bEntry.BakeStatusMessage != nil && *aEntry.BakeStatusMessage != *bEntry.BakeStatusMessage {
		return false
	}
	// Bake start time comparison
	if (aEntry.BakeStartTime == nil) != (bEntry.BakeStartTime == nil) {
		return false
	}
	if aEntry.BakeStartTime != nil && bEntry.BakeStartTime != nil && !aEntry.BakeStartTime.Equal(bEntry.BakeStartTime) {
		return false
	}
	// Bake end time comparison
	if (aEntry.BakeEndTime == nil) != (bEntry.BakeEndTime == nil) {
		return false
	}
	if aEntry.BakeEndTime != nil && bEntry.BakeEndTime != nil && !aEntry.BakeEndTime.Equal(bEntry.BakeEndTime) {
		return false
	}
	return true
}

// environmentInfosEqual compares two environment info lists for equality
func environmentInfosEqual(a, b []kuberikv1alpha1.EnvironmentInfo) bool {
	if len(a) != len(b) {
		return false
	}
	// Create maps for easier comparison
	aMap := make(map[string]kuberikv1alpha1.EnvironmentInfo)
	bMap := make(map[string]kuberikv1alpha1.EnvironmentInfo)
	for _, entry := range a {
		aMap[entry.Environment] = entry
	}
	for _, entry := range b {
		bMap[entry.Environment] = entry
	}
	if len(aMap) != len(bMap) {
		return false
	}
	for k, aEntry := range aMap {
		bEntry, exists := bMap[k]
		if !exists {
			return false
		}
		if aEntry.EnvironmentURL != bEntry.EnvironmentURL {
			return false
		}
		// Compare history
		if !historyEntriesEqual(aEntry.History, bEntry.History) {
			return false
		}
	}
	return true
}

// getMaxHistoryID returns the maximum ID from history entries
func getMaxHistoryID(entries []kuberikrolloutv1alpha1.DeploymentHistoryEntry) int64 {
	var maxID int64 = -1
	for _, entry := range entries {
		if entry.ID != nil && *entry.ID > maxID {
			maxID = *entry.ID
		}
	}
	return maxID
}

// sortHistoryEntriesDescending sorts history entries in descending order by ID
func sortHistoryEntriesDescending(entries []kuberikrolloutv1alpha1.DeploymentHistoryEntry) {
	sort.Slice(entries, func(i, j int) bool {
		idI := getHistoryID(&entries[i])
		idJ := getHistoryID(&entries[j])
		if idI != idJ {
			return idI > idJ
		}
		// Fallback to revision for stable sort
		return getRevision(&entries[i]) > getRevision(&entries[j])
	})
}

// getRevision returns the revision from a history entry or empty string if missing
func getRevision(entry *kuberikrolloutv1alpha1.DeploymentHistoryEntry) string {
	if entry != nil && entry.Version.Revision != nil {
		return *entry.Version.Revision
	}
	return ""
}

// getHistoryID returns the ID from a history entry or -1 if missing
func getHistoryID(entry *kuberikrolloutv1alpha1.DeploymentHistoryEntry) int64 {
	if entry != nil && entry.ID != nil {
		return *entry.ID
	}
	return -1
}

// slicesEqual compares two string slices for equality
func (r *GitHubEnvironmentReconciler) slicesEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// stampPayload stamps site, wave, lockstep, selection and owner on a new
// deployment payload.
func (r *GitHubEnvironmentReconciler) stampPayload(p *deploymentPayload, env *kuberikv1alpha1.Environment, site string, self deploymentOwner) {
	p.Site = site
	p.Wave = r.effectiveWave(env)
	p.Lockstep = env.Spec.Lockstep
	p.Selection = isWaveLeader(env, site)
	p.Owner = &self
}

// canonicalEnv is the canonical tier name of an environment name.
func canonicalEnv(name string) string {
	c, _ := wave.Canonical(name)
	return c
}
