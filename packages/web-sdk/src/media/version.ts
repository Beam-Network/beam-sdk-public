/**
 * The SDK identity sent to the directory and in QoE beacons
 * (`client.sdk` = `beam-web/<semver>`, docs/media-delivery.md section 8.1).
 *
 * Keep `SDK_VERSION` equal to `version` in `packages/web-sdk/package.json`:
 * Core groups beacons and join requests by it.
 */
export const SDK_VERSION = "0.4.0";

export const CLIENT_INFO = { sdk: `beam-web/${SDK_VERSION}`, platform: "browser" } as const;
