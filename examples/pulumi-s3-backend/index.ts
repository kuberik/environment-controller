import * as pulumi from "@pulumi/pulumi";

import { type ClusterArgs, EnvironmentBackend, type NamespaceArgs } from "./backend";

const config = new pulumi.Config();

const backend = new EnvironmentBackend("kuberik-environments", {
    bucketName: config.get("bucketName"),
    prefix: config.get("prefix"),
    clusters: config.requireObject<Record<string, ClusterArgs>>("clusters"),
    namespaces: config.requireObject<Record<string, NamespaceArgs>>("namespaces"),
});

export const bucket = backend.bucket.bucket;
export const queueUrls = backend.queueUrls;
export const controllerRoleArns = backend.controllerRoleArns;
export const namespaceRoleArns = backend.namespaceRoleArns;
