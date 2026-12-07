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

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// EnvironmentStoreSpec says where the Environments that refer to the store
// keep their deployments, and with which credentials. Like a Flux Bucket, the
// location is spec and the credentials (secretRef or serviceAccountName) are
// resolved in the store's own namespace. Environments may only refer to a
// store in their own namespace.
type EnvironmentStoreSpec struct {
	// S3 stores deployments in an S3 (or S3-compatible) bucket.
	// +required
	S3 S3StoreSpec `json:"s3"`
}

// S3StoreSpec locates the bucket of the s3 backend and the credentials for it.
// +kubebuilder:validation:XValidation:rule="has(self.secretRef) != has(self.serviceAccountName)",message="exactly one of secretRef or serviceAccountName is required"
type S3StoreSpec struct {
	// Bucket holds the deployments. Every Environment of a deployment name, in
	// every cluster, must use the same bucket, endpoint and prefix.
	// +required
	// +kubebuilder:validation:MinLength=3
	Bucket string `json:"bucket"`

	// Region of the bucket.
	// +required
	// +kubebuilder:validation:MinLength=1
	Region string `json:"region"`

	// Endpoint of an S3-compatible service, e.g. "https://minio.example.com".
	// Uses path-style addressing. Empty means AWS S3.
	// +optional
	Endpoint string `json:"endpoint,omitempty"`

	// Prefix is prepended to every object key. Defaults to "environments".
	// +optional
	Prefix string `json:"prefix,omitempty"`

	// SecretRef names a Secret in the store's namespace with static keys:
	// "accessKeyID", "secretAccessKey" and optionally "sessionToken" (e.g. for
	// MinIO or R2). Use serviceAccountName on AWS.
	// +optional
	SecretRef *corev1.LocalObjectReference `json:"secretRef,omitempty"`

	// ServiceAccountName selects workload identity: the controller requests a
	// token for this ServiceAccount in the store's namespace (audience
	// sts.amazonaws.com) and assumes the IAM role named by its
	// eks.amazonaws.com/role-arn annotation. The ServiceAccount runs no pods.
	// +optional
	ServiceAccountName string `json:"serviceAccountName,omitempty"`

	// EventsQueueURL is an SQS queue receiving the bucket's object events (S3
	// notifications, through SNS, or EventBridge). When set, a change by any
	// cluster reconciles the Environments of that deployment name at once;
	// otherwise they poll at requeueInterval. Each cluster needs its own queue
	// (the controller consumes it), and the credentials above must be allowed
	// to receive and delete its messages.
	// +optional
	EventsQueueURL string `json:"eventsQueueURL,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:printcolumn:name="Bucket",type=string,JSONPath=`.spec.s3.bucket`
// +kubebuilder:printcolumn:name="Region",type=string,JSONPath=`.spec.s3.region`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// EnvironmentStore holds the deployments of the Environments in its namespace
// that refer to it with spec.backend.storeRef (backend type s3).
type EnvironmentStore struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty,omitzero"`

	// spec defines where and with which credentials deployments are stored
	// +required
	Spec EnvironmentStoreSpec `json:"spec"`
}

// +kubebuilder:object:root=true

// EnvironmentStoreList contains a list of EnvironmentStore
type EnvironmentStoreList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []EnvironmentStore `json:"items"`
}

func init() {
	SchemeBuilder.Register(&EnvironmentStore{}, &EnvironmentStoreList{})
}
