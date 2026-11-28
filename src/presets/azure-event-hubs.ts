import type { Preset } from "../connection/types.js";
import {
  AZURE_EVENT_HUBS_HEARTBEAT_INTERVAL_MS,
  AZURE_EVENT_HUBS_METADATA_MAX_AGE_MS,
  AZURE_EVENT_HUBS_PORT,
  AZURE_EVENT_HUBS_REQUEST_TIMEOUT_MS,
  AZURE_EVENT_HUBS_SESSION_TIMEOUT_MS,
  CLOUD_CONNECTION_TIMEOUT_MS,
} from "../shared/defaults.js";
import { AZURE_EVENT_HUBS_CODECS } from "../shared/codecs.js";
import { fail, optionalString, requireOptions, requireString } from "./internal.js";

const NAME = "azureEventHubs";
const NAMESPACE_NAME = /^[A-Za-z0-9-]+$/;

/** Options for {@link azureEventHubs}. */
export interface AzureEventHubsPresetOptions {
  /**
   * Namespace-level (or event hub-level) connection string:
   * "Endpoint=sb://<namespace>.servicebus.windows.net/;SharedAccessKeyName=...;SharedAccessKey=...".
   * Used as the SASL/PLAIN password.
   */
  connectionString: string;
  /** Namespace name that replaces the one in the Endpoint, e.g. "orders-ns". Default: parsed from the Endpoint. */
  namespace?: string | undefined;
}

/**
 * Azure Event Hubs through its Kafka endpoint (port 9093): SASL/PLAIN with the
 * connection string over TLS, timeouts from the Event Hubs Kafka guide
 * (connect 10000 ms, request 60000 ms, metadataMaxAge 180000 ms below the
 * 240 s idle close, session 30000 ms, heartbeat 3000 ms).
 *
 * Capabilities: `canCreateTopics: false` (create event hubs in the portal, CLI
 * or IaC; kafka-kit then only checks that they exist and throws
 * MissingTopicsError), codecs None and GZIP only, idempotence on.
 *
 * Open facts to verify:
 * - `canCreateTopics: false`: no official doc confirms or denies Kafka CreateTopics
 *   on Event Hubs; kept false until tested on a real namespace.
 * - GZIP availability per tier (the docs conflict).
 * - Whether kafkajs recovers cleanly from the 240 s idle connection close.
 * - Whether `listTopics` (Metadata) works, as the topic check needs.
 * - The 1,046,528-byte request limit is not enforced by kafka-kit.
 *
 * @throws {Error} If the connection string has no `Endpoint=sb://<host>` or no
 *   key. The message never contains the connection string.
 */
export function azureEventHubs(options: AzureEventHubsPresetOptions): Preset {
  const o = requireOptions(NAME, options);
  const connectionString = requireString(NAME, "connectionString", o.connectionString);
  let host = endpointHost(connectionString);
  const namespace = optionalString(NAME, "namespace", o.namespace);
  if (namespace !== undefined) {
    if (!NAMESPACE_NAME.test(namespace)) fail(NAME, "'namespace' must be the namespace name only, e.g. 'orders-ns'");
    host = `${namespace.toLowerCase()}${host.slice(host.indexOf("."))}`;
  }
  return {
    name: NAME,
    brokers: [`${host}:${AZURE_EVENT_HUBS_PORT}`],
    ssl: true,
    sasl: { mechanism: "plain", username: "$ConnectionString", password: connectionString },
    client: { connectionTimeout: CLOUD_CONNECTION_TIMEOUT_MS, requestTimeout: AZURE_EVENT_HUBS_REQUEST_TIMEOUT_MS },
    producer: { metadataMaxAge: AZURE_EVENT_HUBS_METADATA_MAX_AGE_MS },
    consumer: {
      metadataMaxAge: AZURE_EVENT_HUBS_METADATA_MAX_AGE_MS,
      sessionTimeout: AZURE_EVENT_HUBS_SESSION_TIMEOUT_MS,
      heartbeatInterval: AZURE_EVENT_HUBS_HEARTBEAT_INTERVAL_MS,
    },
    capabilities: { canCreateTopics: false, codecs: AZURE_EVENT_HUBS_CODECS, idempotence: true },
  };
}

/** The namespace host from `Endpoint=sb://<host>/`, after checking that a key is present. */
function endpointHost(connectionString: string): string {
  const parts = new Map<string, string>();
  for (const part of connectionString.split(";")) {
    const eq = part.indexOf("=");
    if (eq > 0) parts.set(part.slice(0, eq).trim().toLowerCase(), part.slice(eq + 1).trim());
  }
  const hint =
    "(expected Endpoint=sb://<namespace>.servicebus.windows.net/;SharedAccessKeyName=...;SharedAccessKey=...)";
  const hasKey =
    (parts.has("sharedaccesskeyname") && parts.has("sharedaccesskey")) || parts.has("sharedaccesssignature");
  if (!hasKey) fail(NAME, `'connectionString' has no SharedAccessKeyName/SharedAccessKey ${hint}`);

  let host = "";
  try {
    const url = new URL(parts.get("endpoint") ?? "");
    if (url.protocol === "sb:") host = url.hostname.toLowerCase();
  } catch {
    // Handled below; the URL error would not add anything.
  }
  if (!host.includes(".")) fail(NAME, `'connectionString' has no valid Endpoint ${hint}`);
  return host;
}
