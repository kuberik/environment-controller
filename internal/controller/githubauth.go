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
	"errors"
	"fmt"
	"net/http"

	"context"

	"github.com/google/go-github/v62/github"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	kuberikv1alpha1 "github.com/kuberik/environment-controller/api/v1alpha1"
)

const (
	// ConditionReady is False while the Environment cannot reach GitHub with its
	// token (missing Secret or rejected token). It is removed once the token works.
	ConditionReady = "Ready"

	// ReasonGitHubTokenMissing: the token Secret or its "token" key does not exist.
	ReasonGitHubTokenMissing = "GitHubTokenMissing"
	// ReasonGitHubAuthFailed: GitHub answered 401 or 403 to the token.
	ReasonGitHubAuthFailed = "GitHubAuthFailed"
)

// githubAuthError is a credential problem with a user-facing message.
type githubAuthError struct {
	Reason  string
	Message string
	err     error
}

func (e *githubAuthError) Error() string { return e.Message }
func (e *githubAuthError) Unwrap() error { return e.err }

// asGitHubAuthError classifies err as a credential problem: a missing token
// Secret (already typed) or a 401/403 answer from GitHub (rate limits are not
// ErrorResponses and do not match).
func asGitHubAuthError(err error) *githubAuthError {
	if err == nil {
		return nil
	}
	var ae *githubAuthError
	if errors.As(err, &ae) {
		return ae
	}
	var er *github.ErrorResponse
	if errors.As(err, &er) && er.Response != nil &&
		(er.Response.StatusCode == http.StatusUnauthorized || er.Response.StatusCode == http.StatusForbidden) {
		return &githubAuthError{
			Reason:  ReasonGitHubAuthFailed,
			Message: fmt.Sprintf("GitHub rejected the token (%d %s)", er.Response.StatusCode, er.Message),
			err:     err,
		}
	}
	return nil
}

// reportGitHubAuth sets Ready=False when reconcileErr is a credential problem
// and removes that condition after a clean reconcile. The status is written
// only when the condition changed. Other errors leave the condition untouched.
func (r *GitHubEnvironmentReconciler) reportGitHubAuth(ctx context.Context, env *kuberikv1alpha1.Environment, reconcileErr error) error {
	before := env.Status.DeepCopy()
	if ae := asGitHubAuthError(reconcileErr); ae != nil {
		meta.SetStatusCondition(&env.Status.Conditions, metav1.Condition{
			Type: ConditionReady, Status: metav1.ConditionFalse, Reason: ae.Reason,
			Message: ae.Message, ObservedGeneration: env.Generation,
		})
		if cur := meta.FindStatusCondition(before.Conditions, ConditionReady); cur == nil || cur.Reason != ae.Reason {
			r.event(env, corev1.EventTypeWarning, ae.Reason, ae.Message)
		}
	} else if reconcileErr == nil {
		if c := meta.FindStatusCondition(env.Status.Conditions, ConditionReady); c != nil &&
			(c.Reason == ReasonGitHubTokenMissing || c.Reason == ReasonGitHubAuthFailed) {
			meta.RemoveStatusCondition(&env.Status.Conditions, ConditionReady)
		}
	}
	if equality.Semantic.DeepEqual(before.Conditions, env.Status.Conditions) {
		return nil
	}
	return r.Status().Update(ctx, env)
}
