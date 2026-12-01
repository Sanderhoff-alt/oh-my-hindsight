/**
 * Static registry for Seam 1 Node-side per-request dataplane token resolvers.
 *
 * Prefer passing `x-omh-dataplane-authorization` from Seam 4 middleware when possible;
 * use this registry when Route Handlers must resolve credentials directly in Node.
 */

import { isExtensionEnabled } from "./runtime-config";

export type DataplaneTokenResolver = () => string | undefined | Promise<string | undefined>;

export interface DataplaneTokenResolverEntry {
  /** Matches the package id in OMH_ENABLED_EXTENSIONS for atomic gating. */
  extensionId: string;
  resolver: DataplaneTokenResolver;
}

/**
 * Compiled-in Seam 1 Node-side token resolvers. Concrete auth extensions populate this array.
 */
export const DATAPLANE_TOKEN_RESOLVERS: DataplaneTokenResolverEntry[] = [];

export function filterEnabledTokenResolvers(
  entries: readonly DataplaneTokenResolverEntry[],
  enabledExtensions: readonly string[]
): DataplaneTokenResolverEntry[] {
  return entries.filter((entry) => isExtensionEnabled(entry.extensionId, enabledExtensions));
}
