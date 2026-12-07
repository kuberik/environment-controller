package controller

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	k8sptr "k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"

	kuberikv1alpha1 "github.com/kuberik/environment-controller/api/v1alpha1"
	s3store "github.com/kuberik/environment-controller/internal/backend/s3"
	kuberikrolloutv1alpha1 "github.com/kuberik/rollout-controller/api/v1alpha1"
)

var s3NS int32

// blockingQueue is an SQS queue that never delivers.
type blockingQueue struct{}

func (blockingQueue) ReceiveMessage(ctx context.Context, _ *sqs.ReceiveMessageInput, _ ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func (blockingQueue) DeleteMessageBatch(context.Context, *sqs.DeleteMessageBatchInput, ...func(*sqs.Options)) (*sqs.DeleteMessageBatchOutput, error) {
	return &sqs.DeleteMessageBatchOutput{}, nil
}

var _ = Describe("S3 backend", func() {
	const (
		app    = "s3-app"
		bucket = "envs"
		prefix = "environments"
	)
	var (
		ctx    = context.Background()
		ns     string // cluster A's namespace (dev)
		nsB    string // cluster B's namespace (prod)
		mem    *s3store.MemoryObjects
		recA   *GitHubEnvironmentReconciler // cluster running dev
		recB   *GitHubEnvironmentReconciler // cluster running prod
		newRec func(cluster string) *GitHubEnvironmentReconciler
	)

	BeforeEach(func() {
		mem = s3store.NewMemoryObjects()
		ns = fmt.Sprintf("s3-%d", atomic.AddInt32(&s3NS, 1))
		nsB = ns + "-b"
		Expect(k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}})).To(Succeed())
		Expect(k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: nsB}})).To(Succeed())
		for _, n := range []string{ns, nsB} {
			Expect(k8sClient.Create(ctx, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{
				Name: "kuberik-environments", Namespace: n,
				Annotations: map[string]string{RoleARNAnnotation: "arn:aws:iam::123456789012:role/kuberik-env-" + n},
			}})).To(Succeed())
		}
		newRec = func(cluster string) *GitHubEnvironmentReconciler {
			return &GitHubEnvironmentReconciler{
				Client: k8sClient, Scheme: scheme.Scheme, ClusterID: cluster,
				S3: &S3Backend{
					LoadAWSConfig: func(_ context.Context, region string) (aws.Config, error) {
						return aws.Config{Region: region}, nil
					},
					NewObjectAPI: func(aws.Config) s3store.ObjectAPI { return mem },
				},
			}
		}
		recA, recB = newRec("cluster-a"), newRec("cluster-b")
	})
	AfterEach(func() {
		list := &kuberikv1alpha1.EnvironmentList{}
		Expect(k8sClient.List(ctx, list)).To(Succeed())
		for i := range list.Items {
			e := &list.Items[i]
			if e.Namespace == ns || e.Namespace == nsB {
				controllerutil.RemoveFinalizer(e, DeregisterFinalizer)
				_ = k8sClient.Update(ctx, e)
				_ = k8sClient.Delete(ctx, e)
			}
		}
	})

	entry := func(id int64, rev, tag string) kuberikrolloutv1alpha1.DeploymentHistoryEntry {
		return kuberikrolloutv1alpha1.DeploymentHistoryEntry{
			ID: k8sptr.To(id), Version: kuberikrolloutv1alpha1.VersionInfo{Tag: tag, Revision: k8sptr.To(rev)},
			BakeStatus: k8sptr.To("Succeeded"), Timestamp: metav1.Now(),
		}
	}
	mkRollout := func(ns, name string, history ...kuberikrolloutv1alpha1.DeploymentHistoryEntry) {
		ro := &kuberikrolloutv1alpha1.Rollout{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Spec:       kuberikrolloutv1alpha1.RolloutSpec{ReleasesImagePolicy: corev1.LocalObjectReference{Name: "p"}},
		}
		Expect(k8sClient.Create(ctx, ro)).To(Succeed())
		cands, src, err := publishCatalogue(ctx, k8sClient, ns, name, []kuberikrolloutv1alpha1.VersionInfo{
			{Tag: "v1", Revision: k8sptr.To(wRevA)},
			{Tag: "v2", Revision: k8sptr.To(wRevB)},
			{Tag: "v3", Revision: k8sptr.To(wRevC)},
		})
		Expect(err).NotTo(HaveOccurred())
		ro.Status = kuberikrolloutv1alpha1.RolloutStatus{History: history, Candidates: cands, ReleaseSource: src}
		Expect(k8sClient.Status().Update(ctx, ro)).To(Succeed())
	}
	mkEnv := func(ns, name, rollout, tier, site string, backend kuberikv1alpha1.BackendConfig) *kuberikv1alpha1.Environment {
		e := &kuberikv1alpha1.Environment{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Spec: kuberikv1alpha1.EnvironmentSpec{
				RolloutRef: corev1.LocalObjectReference{Name: rollout},
				Name:       app, Environment: tier, Site: site, Backend: backend,
			},
		}
		Expect(k8sClient.Create(ctx, e)).To(Succeed())
		return e
	}
	s3Config := func() *kuberikv1alpha1.S3BackendConfig {
		return &kuberikv1alpha1.S3BackendConfig{
			Bucket: bucket, Region: "us-east-1", Prefix: prefix, ServiceAccountName: "kuberik-environments",
		}
	}
	s3Backend := kuberikv1alpha1.BackendConfig{Type: "s3", Project: "team/app", S3: s3Config()}
	reconcile := func(r *GitHubEnvironmentReconciler, e *kuberikv1alpha1.Environment) {
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: e.Name, Namespace: e.Namespace}})
		Expect(err).NotTo(HaveOccurred())
	}
	gateAllowed := func(e *kuberikv1alpha1.Environment) *[]string {
		cur := &kuberikv1alpha1.Environment{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: e.Name, Namespace: e.Namespace}, cur)).To(Succeed())
		Expect(cur.Status.RolloutGateRef).NotTo(BeNil())
		g := &kuberikrolloutv1alpha1.RolloutGate{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: cur.Status.RolloutGateRef.Name, Namespace: e.Namespace}, g)).To(Succeed())
		return g.Spec.AllowedVersions
	}

	It("gates prod in one cluster on what dev baked in another, through the shared bucket", func() {
		mkRollout(ns, "dev", entry(2, wRevB, "v2"), entry(1, wRevA, "v1"))
		mkRollout(nsB, "prod", entry(1, wRevA, "v1"))
		dev := mkEnv(ns, "dev", "dev", "dev", "dev-site", s3Backend)
		prod := mkEnv(nsB, "prod", "prod", "prod", "prod-site", s3Backend)

		reconcile(recA, dev)
		reconcile(recB, prod)
		reconcile(recB, prod)

		Expect(*gateAllowed(prod)).To(ConsistOf("v1", "v2"))

		keys := mem.Keys()
		Expect(keys).NotTo(BeEmpty())
		devPrefix := prefix + "/team/app/deploy:kuberik%2F" + app + "/kuberik%2F" + app + "%2Fdev/"
		Expect(slices.ContainsFunc(keys, func(k string) bool { return strings.HasPrefix(k, devPrefix) })).To(BeTrue(), "keys: %v", keys)

		// A second reconcile of an unchanged world writes nothing new.
		puts := mem.CallCount("PutObject")
		reconcile(recA, dev)
		Expect(mem.CallCount("PutObject")).To(Equal(puts))
	})

	It("maps S3 change events to every Environment of the deployment name", func() {
		mkRollout(ns, "dev", entry(1, wRevA, "v1"))
		mkRollout(nsB, "prod")
		dev := mkEnv(ns, "dev", "dev", "dev", "dev-site", s3Backend)
		mkEnv(nsB, "prod", "prod", "prod", "prod-site", s3Backend)
		mkEnv(nsB, "other", "prod", "prod", "x", kuberikv1alpha1.BackendConfig{Type: "s3", Project: "team/other", S3: s3Config()})
		reconcile(recA, dev)

		events := make(chan event.GenericEvent, 10)
		keys := mem.Keys()
		refs := make([]s3store.ObjectRef, 0, len(keys)+1)
		for _, k := range keys {
			refs = append(refs, s3store.ObjectRef{Bucket: bucket, Key: k})
		}
		refs = append(refs, s3store.ObjectRef{Bucket: "elsewhere", Key: mem.Keys()[0]})
		recB.s3EventsHandler(events)(ctx, refs)
		close(events)
		var names []string
		for ev := range events {
			if ev.Object.GetNamespace() == ns || ev.Object.GetNamespace() == nsB {
				names = append(names, ev.Object.GetName())
			}
		}
		Expect(names).To(ConsistOf("dev", "prod"))
	})

	It("rejects an s3 Environment without spec.backend.s3", func() {
		e := &kuberikv1alpha1.Environment{
			ObjectMeta: metav1.ObjectMeta{Name: "bad", Namespace: ns},
			Spec: kuberikv1alpha1.EnvironmentSpec{
				RolloutRef: corev1.LocalObjectReference{Name: "r"}, Name: app, Environment: "dev",
				Backend: kuberikv1alpha1.BackendConfig{Type: "s3", Project: "team/app"},
			},
		}
		Expect(k8sClient.Create(ctx, e)).To(MatchError(ContainSubstring("s3 backend requires spec.backend.s3")))
	})

	It("needs a ServiceAccount with an IAM role, and caches stores per role", func() {
		env := &kuberikv1alpha1.Environment{ObjectMeta: metav1.ObjectMeta{Namespace: ns}, Spec: kuberikv1alpha1.EnvironmentSpec{Backend: s3Backend}}
		env.Spec.Backend.S3 = s3Config()
		env.Spec.Backend.S3.ServiceAccountName = "missing"
		_, err := recA.getBackend(ctx, env)
		Expect(err).To(MatchError(ContainSubstring("failed to get ServiceAccount missing")))

		Expect(k8sClient.Create(ctx, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "plain", Namespace: ns}})).To(Succeed())
		env.Spec.Backend.S3.ServiceAccountName = "plain"
		_, err = recA.getBackend(ctx, env)
		Expect(err).To(MatchError(ContainSubstring(RoleARNAnnotation)))

		env.Spec.Backend.S3 = s3Config()
		a, err := recA.getBackend(ctx, env)
		Expect(err).NotTo(HaveOccurred())
		b, err := recA.getBackend(ctx, env)
		Expect(err).NotTo(HaveOccurred())
		Expect(a).To(BeIdenticalTo(b), "stores are cached per ServiceAccount, role, bucket and prefix")

		other := env.DeepCopy()
		other.Spec.Backend.S3.Bucket = "another-bucket"
		c, err := recA.getBackend(ctx, other)
		Expect(err).NotTo(HaveOccurred())
		Expect(c).NotTo(BeIdenticalTo(a))
	})

	It("starts one watcher per events queue while started", func() {
		var started atomic.Int32
		recA.S3.NewQueueAPI = func(cfg aws.Config) s3store.QueueAPI {
			started.Add(1)
			Expect(cfg.Region).To(Equal("eu-central-1"), "region comes from the queue URL")
			return blockingQueue{}
		}
		env := &kuberikv1alpha1.Environment{ObjectMeta: metav1.ObjectMeta{Namespace: ns}, Spec: kuberikv1alpha1.EnvironmentSpec{Backend: s3Backend}}
		env.Spec.Backend.S3 = s3Config()
		env.Spec.Backend.S3.EventsQueueURL = "https://sqs.eu-central-1.amazonaws.com/123456789012/kuberik-environments-dev"

		// Not started (not leader): no watcher.
		_, err := recA.getBackend(ctx, env)
		Expect(err).NotTo(HaveOccurred())
		Expect(started.Load()).To(BeZero())

		runCtx, cancel := context.WithCancel(ctx)
		DeferCleanup(cancel)
		recA.S3.handle = func(context.Context, []s3store.ObjectRef) {}
		go func() { _ = recA.S3.Start(runCtx) }()
		Eventually(func() int32 {
			_, _ = recA.getBackend(ctx, env)
			return started.Load()
		}).Should(Equal(int32(1)))
		_, _ = recA.getBackend(ctx, env)
		Consistently(started.Load).Should(Equal(int32(1)))
	})

	It("names STS sessions within limits", func() {
		Expect(roleSessionName("team", "deployer")).To(Equal("env-ctrl@team.deployer"))
		Expect(roleSessionName(strings.Repeat("n", 63), strings.Repeat("s", 63))).To(HaveLen(64))
	})
})
