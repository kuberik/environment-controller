package controller

import (
	"context"
	"fmt"
	"sync/atomic"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	kuberikv1alpha1 "github.com/kuberik/environment-controller/api/v1alpha1"
	kuberikrolloutv1alpha1 "github.com/kuberik/rollout-controller/api/v1alpha1"
)

var authNS int32

var _ = Describe("GitHub credentials on the Environment", func() {
	var (
		ctx  = context.Background()
		fake *fakeGitHub
		ns   string
		rec  *GitHubEnvironmentReconciler
		env  *kuberikv1alpha1.Environment
	)

	reconcile := func() error {
		_, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: env.Name, Namespace: ns}})
		return err
	}
	ready := func() *metav1.Condition {
		cur := &kuberikv1alpha1.Environment{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: env.Name, Namespace: ns}, cur)).To(Succeed())
		return meta.FindStatusCondition(cur.Status.Conditions, ConditionReady)
	}
	createToken := func() {
		Expect(k8sClient.Create(ctx, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "github-token", Namespace: ns},
			Data:       map[string][]byte{"token": []byte("fake")},
		})).To(Succeed())
	}

	BeforeEach(func() {
		fake = newFakeGitHub()
		ns = fmt.Sprintf("ghauth-%d", atomic.AddInt32(&authNS, 1))
		Expect(k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}})).To(Succeed())
		ro := &kuberikrolloutv1alpha1.Rollout{
			ObjectMeta: metav1.ObjectMeta{Name: "rollout", Namespace: ns},
			Spec:       kuberikrolloutv1alpha1.RolloutSpec{ReleasesImagePolicy: corev1.LocalObjectReference{Name: "p"}},
		}
		Expect(k8sClient.Create(ctx, ro)).To(Succeed())
		env = &kuberikv1alpha1.Environment{
			ObjectMeta: metav1.ObjectMeta{Name: "env", Namespace: ns},
			Spec: kuberikv1alpha1.EnvironmentSpec{
				RolloutRef: corev1.LocalObjectReference{Name: "rollout"},
				Name:       "authapp", Environment: "prod",
				Backend: kuberikv1alpha1.BackendConfig{Type: "github", Project: "o/r", Secret: "github-token"},
			},
		}
		Expect(k8sClient.Create(ctx, env)).To(Succeed())
		rec = &GitHubEnvironmentReconciler{Client: k8sClient, Scheme: scheme.Scheme, GitHubBaseURL: fake.URL(), ClusterID: "cluster-self"}
	})
	AfterEach(func() {
		cur := &kuberikv1alpha1.Environment{}
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: env.Name, Namespace: ns}, cur); err == nil {
			controllerutil.RemoveFinalizer(cur, DeregisterFinalizer)
			_ = k8sClient.Update(ctx, cur)
			_ = k8sClient.Delete(ctx, cur)
		}
		fake.Close()
	})

	It("reports a missing token Secret and clears it once the Secret exists", func() {
		Expect(reconcile()).NotTo(Succeed())
		c := ready()
		Expect(c).NotTo(BeNil())
		Expect(c.Status).To(Equal(metav1.ConditionFalse))
		Expect(c.Reason).To(Equal(ReasonGitHubTokenMissing))
		Expect(c.Message).To(Equal(fmt.Sprintf("Secret %s/github-token not found", ns)))

		// Repeating the failure does not rewrite the status.
		before := c.LastTransitionTime
		Expect(reconcile()).NotTo(Succeed())
		Expect(ready().LastTransitionTime).To(Equal(before))

		createToken()
		Expect(reconcile()).To(Succeed())
		Expect(ready()).To(BeNil())
	})

	DescribeTable("reports a token GitHub rejects and clears it when the token works",
		func(code int) {
			createToken()
			fake.setAuthFail(code)
			Expect(reconcile()).NotTo(Succeed())
			c := ready()
			Expect(c).NotTo(BeNil())
			Expect(c.Status).To(Equal(metav1.ConditionFalse))
			Expect(c.Reason).To(Equal(ReasonGitHubAuthFailed))
			Expect(c.Message).To(Equal(fmt.Sprintf("GitHub rejected the token (%d Bad credentials)", code)))

			fake.setAuthFail(0)
			Expect(reconcile()).To(Succeed())
			Expect(ready()).To(BeNil())
		},
		Entry("401", 401),
		Entry("403", 403),
	)
})
