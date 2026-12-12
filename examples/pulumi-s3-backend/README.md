# S3 + SQS backend: AWS resources (Pulumi)

The AWS side of the environment-controller's `s3` backend, as a reusable
Pulumi component (`backend.ts`) and a small program around it (`index.ts`).

It creates:

- **One bucket** shared by every cluster (versioned, private, EventBridge
  notifications on). Deployments live under
  `<prefix>/<owner>/<repo>/<task>/<environment>/<id>.json`.
- **Per cluster**, an SQS queue fed by an EventBridge rule on the bucket's
  `Object Created` events.
- **Per namespace**, an IAM role (`kuberik-env-<namespace>`) trusted by the
  namespace's ServiceAccount (default `kuberik-environments`) in every cluster.
  It may read and write only the namespace's projects, or only some deployment
  names in them, and consume the queues. The controller requests a token for
  that ServiceAccount and assumes the role for every Environment of the
  namespace. The controller itself needs no AWS credentials.

## Use

```sh
npm install
cp Pulumi.example.yaml Pulumi.prod.yaml   # edit clusters and namespaces
pulumi stack init prod
pulumi up
```

Then, in each namespace of each cluster, create the ServiceAccount and an
EnvironmentStore for the bucket and that cluster's queue, and point the
Environments at the store:

```yaml
apiVersion: v1
kind: ServiceAccount
metadata:
  name: kuberik-environments
  annotations:
    eks.amazonaws.com/role-arn: <namespaceRoleArns[namespace]>
---
apiVersion: environments.kuberik.com/v1alpha1
kind: EnvironmentStore
metadata:
  name: default
spec:
  s3:
    bucket: <bucket>
    region: us-east-1
    serviceAccountName: kuberik-environments
    eventsQueueURL: <queueUrls[cluster]>   # optional
---
apiVersion: environments.kuberik.com/v1alpha1
kind: Environment
spec:
  backend:
    type: s3
    project: acme/payments
    storeRef:
      name: default
```

The ServiceAccount needs no pods; the controller only requests tokens for it.

## Notes

- Clusters in other AWS accounts work as long as their OIDC providers are
  registered in the bucket's account (the namespace roles trust them there).
- Restricting a namespace to `deployments` scopes keys by task. The task
  segment is `url.PathEscape("deploy:kuberik/<name>")`, for example
  `deploy:kuberik%2Fweb`; `taskSegment()` computes it.
- Every write of every cluster reaches every queue. Queues keep messages for an
  hour; a controller that was down catches up through its normal requeue.
