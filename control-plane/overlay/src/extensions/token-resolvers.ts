/**
 * Static registry for Seam 1 Node-side per-request dataplane token resolvers.
 */

import { filterByEnabledExtensions } from "./runtime-config";

export type DataplaneTokenResolver = () => string | undefined | Promise<string | undefined>;

export interface DataplaneTokenResolverEntry {
  extensionId: string;
  resolver: DataplaneTokenResolver;
}

export const DATAPLANE_TOKEN_RESOLVERS: DataplaneTokenResolverEntry[] = [];

export const filterEnabledTokenResolvers = (
  entries: readonly DataplaneTokenResolverEntry[],
  enabledExtensions: readonly string[]
): DataplaneTokenResolverEntry[] => filterByEnabledExtensions(entries, enabledExtensions);
