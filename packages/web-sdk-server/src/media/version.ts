/** The SDK name and platform a Node server reports in directory joins and beacons (spec 8.1). */
export const MEDIA_SDK_VERSION = "0.2.0";

export const MEDIA_SDK_CLIENT = { sdk: `beam-node/${MEDIA_SDK_VERSION}`, platform: "server-node" } as const;
