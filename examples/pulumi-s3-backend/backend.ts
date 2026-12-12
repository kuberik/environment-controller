import * as aws from "@pulumi/aws";
import * as pulumi from "@pulumi/pulumi";

/** A cluster that runs an environment-controller with the s3 backend. */
export interface ClusterArgs {
    /** ARN of the cluster's IAM OIDC provider (IRSA). */
    oidcProviderArn: pulumi.Input<string>;
}

/** A namespace that holds Environments using the s3 backend. */
export interface NamespaceArgs {
    /** ServiceAccount the EnvironmentStores name in spec.s3.serviceAccountName. */
    serviceAccount?: string;
    /** Projects (spec.backend.project, "<owner>/<repo>") the namespace may read and write. */
    projects: string[];
    /**
     * Restrict access to these deployment names (spec.name) inside the
     * projects. Omit to allow every deployment name of the projects.
     */
    deployments?: string[];
}

export interface EnvironmentBackendArgs {
    /** Bucket name. Defaults to an auto-named bucket. */
    bucketName?: string;
    /** Key prefix, the EnvironmentStore's spec.s3.prefix (default environments). */
    prefix?: string;
    /** Clusters by name. Each gets an SQS queue of bucket changes. */
    clusters: Record<string, ClusterArgs>;
    /** Namespaces by name. Each gets one IAM role trusted by its ServiceAccount in every cluster. */
    namespaces: Record<string, NamespaceArgs>;
    /** Prefix of the IAM role names; the namespace is appended. */
    roleNamePrefix?: string;
    /** How long old object versions are kept (days). */
    noncurrentVersionDays?: number;
}

export const DEFAULT_NAMESPACE_SERVICE_ACCOUNT = "kuberik-environments";

/**
 * Go's url.PathEscape, which the controller uses for the task segment of a
 * key: everything but unreserved characters and $&+:=@ is percent-encoded.
 */
export function pathEscape(s: string): string {
    return Array.from(new TextEncoder().encode(s))
        .map((b) => {
            const c = String.fromCharCode(b);
            return /[A-Za-z0-9\-_.~$&+:=@]/.test(c) ? c : `%${b.toString(16).toUpperCase().padStart(2, "0")}`;
        })
        .join("");
}

/** The task key segment of a deployment name (spec.name), as the controller writes it. */
export function taskSegment(deploymentName: string): string {
    const name = deploymentName.startsWith("kuberik/") ? deploymentName : `kuberik/${deploymentName}`;
    return pathEscape(`deploy:${name}`);
}

/** Key patterns (without the bucket) a namespace may use. */
export function namespaceKeyPatterns(prefix: string, ns: NamespaceArgs): string[] {
    const base = prefix ? `${prefix.replace(/^\/+|\/+$/g, "")}/` : "";
    return ns.projects.flatMap((project) => {
        if (!/^[A-Za-z0-9._-]+\/[A-Za-z0-9._-]+$/.test(project)) {
            throw new Error(`project ${project} must be "<owner>/<repo>"`);
        }
        if (!ns.deployments?.length) {
            return [`${base}${project}/*`];
        }
        return ns.deployments.map((d) => `${base}${project}/${taskSegment(d)}/*`);
    });
}

function issuerOf(oidcProviderArn: pulumi.Input<string>): pulumi.Output<string> {
    return pulumi.output(oidcProviderArn).apply((arn) => {
        const i = arn.indexOf(":oidc-provider/");
        if (i < 0) {
            throw new Error(`${arn} is not an IAM OIDC provider ARN`);
        }
        return arn.slice(i + ":oidc-provider/".length);
    });
}

/**
 * EnvironmentBackend is the AWS side of the environment-controller's s3
 * backend: one bucket shared by every cluster, an SQS queue of bucket changes
 * per cluster (fed by EventBridge), and per namespace an IAM role trusted by
 * the namespace's ServiceAccount in every cluster, limited to the namespace's
 * project prefixes (plus consuming the queues). The controller requests a
 * token for that ServiceAccount and assumes the role, so a namespace can never
 * write another namespace's deployments. The controller itself needs no AWS
 * credentials.
 */
export class EnvironmentBackend extends pulumi.ComponentResource {
    public readonly bucket: aws.s3.Bucket;
    public readonly queueUrls: Record<string, pulumi.Output<string>> = {};
    public readonly namespaceRoleArns: Record<string, pulumi.Output<string>> = {};

    constructor(name: string, args: EnvironmentBackendArgs, opts?: pulumi.ComponentResourceOptions) {
        super("kuberik:environments:S3Backend", name, {}, opts);
        const parent = { parent: this };
        const prefix = (args.prefix ?? "environments").replace(/^\/+|\/+$/g, "");
        const rolePrefix = args.roleNamePrefix ?? "kuberik-env-";

        this.bucket = new aws.s3.Bucket(name, { bucket: args.bucketName, forceDestroy: false }, parent);
        new aws.s3.BucketPublicAccessBlock(
            name,
            {
                bucket: this.bucket.id,
                blockPublicAcls: true,
                blockPublicPolicy: true,
                ignorePublicAcls: true,
                restrictPublicBuckets: true,
            },
            parent,
        );
        new aws.s3.BucketOwnershipControls(
            name,
            { bucket: this.bucket.id, rule: { objectOwnership: "BucketOwnerEnforced" } },
            parent,
        );
        // Statuses are appended by rewriting the deployment object; old versions
        // keep the history recoverable for a while.
        const versioning = new aws.s3.BucketVersioning(
            name,
            { bucket: this.bucket.id, versioningConfiguration: { status: "Enabled" } },
            parent,
        );
        new aws.s3.BucketLifecycleConfiguration(
            name,
            {
                bucket: this.bucket.id,
                rules: [
                    {
                        id: "expire-noncurrent",
                        status: "Enabled",
                        filter: {},
                        noncurrentVersionExpiration: { noncurrentDays: args.noncurrentVersionDays ?? 30 },
                    },
                ],
            },
            { parent: this, dependsOn: [versioning] },
        );
        new aws.s3.BucketNotification(name, { bucket: this.bucket.id, eventbridge: true }, parent);

        const queueArns: pulumi.Output<string>[] = [];
        for (const cluster of Object.keys(args.clusters)) {
            const queue = new aws.sqs.Queue(
                `${name}-${cluster}`,
                {
                    messageRetentionSeconds: 3600,
                    receiveWaitTimeSeconds: 20,
                    visibilityTimeoutSeconds: 30,
                    sqsManagedSseEnabled: true,
                },
                parent,
            );
            const rule = new aws.cloudwatch.EventRule(
                `${name}-${cluster}`,
                {
                    description: `kuberik environment changes for cluster ${cluster}`,
                    eventPattern: this.bucket.bucket.apply((b) =>
                        JSON.stringify({
                            source: ["aws.s3"],
                            "detail-type": ["Object Created"],
                            detail: { bucket: { name: [b] }, object: { key: [{ prefix: `${prefix}/` }] } },
                        }),
                    ),
                },
                parent,
            );
            new aws.cloudwatch.EventTarget(`${name}-${cluster}`, { rule: rule.name, arn: queue.arn }, parent);
            new aws.sqs.QueuePolicy(
                `${name}-${cluster}`,
                {
                    queueUrl: queue.url,
                    policy: pulumi.all([queue.arn, rule.arn]).apply(([queueArn, ruleArn]) =>
                        JSON.stringify({
                            Version: "2012-10-17",
                            Statement: [
                                {
                                    Effect: "Allow",
                                    Principal: { Service: "events.amazonaws.com" },
                                    Action: "sqs:SendMessage",
                                    Resource: queueArn,
                                    Condition: { ArnEquals: { "aws:SourceArn": ruleArn } },
                                },
                            ],
                        }),
                    ),
                },
                parent,
            );

            this.queueUrls[cluster] = queue.url;
            queueArns.push(queue.arn);
        }

        const clusters = Object.values(args.clusters);
        for (const [namespace, ns] of Object.entries(args.namespaces)) {
            const sa = ns.serviceAccount ?? DEFAULT_NAMESPACE_SERVICE_ACCOUNT;
            const patterns = namespaceKeyPatterns(prefix, ns);
            const role = new aws.iam.Role(
                `${name}-${namespace}`,
                {
                    name: `${rolePrefix}${namespace}`,
                    assumeRolePolicy: pulumi
                        .all(clusters.map((c) => pulumi.all([c.oidcProviderArn, issuerOf(c.oidcProviderArn)])))
                        .apply((providers) =>
                            JSON.stringify({
                                Version: "2012-10-17",
                                Statement: providers.map(([arn, iss]) => ({
                                    Effect: "Allow",
                                    Principal: { Federated: arn },
                                    Action: "sts:AssumeRoleWithWebIdentity",
                                    Condition: {
                                        StringEquals: {
                                            [`${iss}:sub`]: `system:serviceaccount:${namespace}:${sa}`,
                                            [`${iss}:aud`]: "sts.amazonaws.com",
                                        },
                                    },
                                })),
                            }),
                        ),
                },
                parent,
            );
            new aws.iam.RolePolicy(
                `${name}-${namespace}`,
                {
                    role: role.id,
                    policy: pulumi.all([this.bucket.arn, pulumi.all(queueArns)]).apply(([bucketArn, queues]) =>
                        JSON.stringify({
                            Version: "2012-10-17",
                            Statement: [
                                {
                                    Effect: "Allow",
                                    Action: ["s3:GetObject", "s3:PutObject"],
                                    Resource: patterns.map((p) => `${bucketArn}/${p}`),
                                },
                                {
                                    Effect: "Allow",
                                    Action: "s3:ListBucket",
                                    Resource: bucketArn,
                                    Condition: { StringLike: { "s3:prefix": patterns } },
                                },
                                // The controller consumes the cluster's queue
                                // with the credentials of the first Environment
                                // naming it.
                                {
                                    Effect: "Allow",
                                    Action: [
                                        "sqs:ReceiveMessage",
                                        "sqs:DeleteMessage",
                                        "sqs:ChangeMessageVisibility",
                                        "sqs:GetQueueAttributes",
                                    ],
                                    Resource: queues,
                                },
                            ],
                        }),
                    ),
                },
                parent,
            );
            this.namespaceRoleArns[namespace] = role.arn;
        }

        this.registerOutputs({
            bucket: this.bucket.bucket,
            queueUrls: this.queueUrls,
            namespaceRoleArns: this.namespaceRoleArns,
        });
    }
}
