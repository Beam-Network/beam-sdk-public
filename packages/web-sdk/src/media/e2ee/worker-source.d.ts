/**
 * The SFrame worker bundle as text, produced at build time from `worker.ts`
 * (see `tsup.config.ts`) so the SDK can start the worker from a blob URL
 * without the app serving an extra file.
 */
declare module "virtual:beam-sframe-worker" {
  const source: string;
  export default source;
}
