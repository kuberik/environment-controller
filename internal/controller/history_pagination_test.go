package controller

import (
	"context"
	"fmt"
	"net/url"
	"testing"

	"github.com/google/go-github/v62/github"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sptr "k8s.io/utils/ptr"

	kuberikv1alpha1 "github.com/kuberik/environment-controller/api/v1alpha1"
	kuberikrolloutv1alpha1 "github.com/kuberik/rollout-controller/api/v1alpha1"
)

// A site's own deployment of a revision must be found even when more than one
// page of other sites deployed the same revision after it; otherwise every
// sync creates a duplicate.
func TestSyncDeploymentHistoryFindsOwnDeploymentBeyondFirstPage(t *testing.T) {
	f := newFakeGitHub()
	defer f.Close()
	gh := github.NewClient(nil)
	gh.BaseURL, _ = url.Parse(f.URL() + "/")

	const (
		rev   = "aaaaaaa1111111111111111111111111111111aa"
		task  = "deploy:kuberik/shop"
		ghEnv = "kuberik/shop/prod"
	)
	r := &GitHubEnvironmentReconciler{ClusterID: "cluster-self"}
	env := &kuberikv1alpha1.Environment{
		ObjectMeta: metav1.ObjectMeta{Name: "shop", Namespace: "ns"},
		Spec: kuberikv1alpha1.EnvironmentSpec{
			RolloutRef:  corev1.LocalObjectReference{Name: "shop"},
			Name:        "shop",
			Environment: "prod",
			Site:        "self",
			Backend:     kuberikv1alpha1.BackendConfig{Type: "github", Project: "o/r"},
		},
	}
	version := map[string]any{"tag": "v1", "revision": rev}
	f.addDeployment(task, ghEnv, rev, map[string]any{
		"id": "7", "version": version, "site": "self", "wave": 1,
		"owner": map[string]any{"cluster": "cluster-self", "namespace": "ns", "name": "shop"},
	})
	// 150 other sites deploy the same revision afterwards (default page is 30).
	for i := 0; i < 150; i++ {
		f.addDeployment(task, ghEnv, rev, map[string]any{
			"id": "7", "version": version, "site": fmt.Sprintf("other-%03d", i), "wave": 1,
			"owner": map[string]any{"cluster": fmt.Sprintf("cluster-%03d", i), "namespace": "ns", "name": "shop"},
		})
	}
	rollout := &kuberikrolloutv1alpha1.Rollout{Status: kuberikrolloutv1alpha1.RolloutStatus{
		History: []kuberikrolloutv1alpha1.DeploymentHistoryEntry{{
			ID:         k8sptr.To(int64(7)),
			Version:    kuberikrolloutv1alpha1.VersionInfo{Tag: "v1", Revision: k8sptr.To(rev)},
			BakeStatus: k8sptr.To("Succeeded"),
			Timestamp:  metav1.Now(),
		}},
	}}

	for i := 0; i < 3; i++ {
		if err := r.syncDeploymentHistory(withReconcileCache(context.Background()), gh.Repositories, env, rollout); err != nil {
			t.Fatal(err)
		}
	}
	created := 0
	f.mu.Lock()
	for _, c := range f.calls {
		if c == "POST /repos/o/r/deployments" {
			created++
		}
	}
	f.mu.Unlock()
	if created != 0 {
		t.Fatalf("sync created %d duplicate deployments, want 0", created)
	}
}
