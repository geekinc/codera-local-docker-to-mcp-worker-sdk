// The SQS operations a worker needs, behind a small interface so the poll
// algorithm can be tested without AWS. The default transport uses
// @aws-sdk/client-sqs with the short-lived credentials from registration.
import {
  ChangeMessageVisibilityCommand,
  DeleteMessageCommand,
  ReceiveMessageCommand,
  SQSClient,
} from "@aws-sdk/client-sqs";
import type { AwsTemporaryCredentials } from "./shared-types/index";

export interface SqsMessage {
  body: string;
  receiptHandle: string;
  messageId?: string;
}

export interface SqsTransport {
  /** Long-poll `queueUrl`. Must reject (or resolve) promptly when `signal` aborts. */
  receive(queueUrl: string, maxMessages: number, waitTimeSeconds: number, signal: AbortSignal): Promise<SqsMessage[]>;
  delete(queueUrl: string, receiptHandle: string): Promise<void>;
  changeVisibility(queueUrl: string, receiptHandle: string, visibilityTimeoutSeconds: number): Promise<void>;
  destroy?(): void;
}

export interface SqsTransportConfig {
  region: string;
  /** Always returns the current credentials (they are refreshed in place). */
  credentials: () => AwsTemporaryCredentials;
}

export type SqsTransportFactory = (config: SqsTransportConfig) => SqsTransport;

export const awsSqsTransport: SqsTransportFactory = ({ region, credentials }) => {
  const client = new SQSClient({
    region,
    // A provider: the SDK re-reads it when the cached identity is within
    // 5 minutes of `expiration`, which is when the worker refreshes it.
    credentials: async () => {
      const c = credentials();
      return {
        accessKeyId: c.accessKeyId,
        secretAccessKey: c.secretAccessKey,
        sessionToken: c.sessionToken,
        expiration: new Date(c.expiresAt),
      };
    },
  });
  return {
    async receive(queueUrl, maxMessages, waitTimeSeconds, signal) {
      const out = await client.send(
        new ReceiveMessageCommand({
          QueueUrl: queueUrl,
          MaxNumberOfMessages: Math.max(1, Math.min(10, Math.floor(maxMessages))),
          WaitTimeSeconds: Math.max(0, Math.min(20, Math.round(waitTimeSeconds))),
        }),
        { abortSignal: signal },
      );
      return (out.Messages ?? [])
        .filter((m) => typeof m.ReceiptHandle === "string")
        .map((m) => ({ body: m.Body ?? "", receiptHandle: m.ReceiptHandle as string, messageId: m.MessageId }));
    },
    async delete(queueUrl, receiptHandle) {
      await client.send(new DeleteMessageCommand({ QueueUrl: queueUrl, ReceiptHandle: receiptHandle }));
    },
    async changeVisibility(queueUrl, receiptHandle, visibilityTimeoutSeconds) {
      await client.send(
        new ChangeMessageVisibilityCommand({
          QueueUrl: queueUrl,
          ReceiptHandle: receiptHandle,
          VisibilityTimeout: Math.max(0, Math.min(43_200, Math.ceil(visibilityTimeoutSeconds))),
        }),
      );
    },
    destroy() {
      client.destroy();
    },
  };
};

/** Errors that mean the AWS credentials are no longer good. */
export function isCredentialError(err: unknown): boolean {
  const name = (err as { name?: unknown } | null)?.name;
  return (
    typeof name === "string" &&
    ["ExpiredToken", "ExpiredTokenException", "InvalidClientTokenId", "UnrecognizedClientException", "AccessDenied", "AccessDeniedException", "InvalidAccessKeyId", "SignatureDoesNotMatch"].includes(name)
  );
}

export function isAbortError(err: unknown): boolean {
  const name = (err as { name?: unknown } | null)?.name;
  return name === "AbortError";
}
