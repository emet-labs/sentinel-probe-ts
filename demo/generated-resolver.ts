/**
 * Bun preload for the production-change role processes (#471).
 *
 * The generated Protobuf tree lives at the repository root, in
 * `.generated/typescript/`, which has no `node_modules` above it. Bun therefore
 * cannot resolve the generated files' `@bufbuild/protobuf` imports. `NODE_PATH`
 * is not enough: Bun 1.3 resolves the bare package from it, but not the
 * `@bufbuild/protobuf/codegenv2` subpath export the generated files use, and a
 * runtime `onResolve` hook is not consulted for bare specifiers.
 *
 * This preload rewrites those specifiers, only in files under
 * `.generated/typescript/`, to the absolute files that this SDK's own
 * `node_modules` resolves. That is the lockfile's single copy, the same one
 * `src/` imports and the one `tsconfig.build.json`'s `paths` pin. It is
 * spawned with `bun --preload`. No symlink is created and the generated tree
 * does not move.
 */
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

const PROTOBUF_SPECIFIER =
  /(["'])(@bufbuild\/protobuf(?:\/[A-Za-z0-9_-]+)?)\1/g;
const GENERATED_FILE = /[\\/]\.generated[\\/]typescript[\\/].*\.ts$/;

/**
 * Replaces every quoted `@bufbuild/protobuf` or `@bufbuild/protobuf/<subpath>`
 * specifier in `source` with `resolve(specifier)`. Pure, for the unit test.
 */
export function rewriteProtobufSpecifiers(
  source: string,
  resolve: (specifier: string) => string,
): string {
  return source.replace(
    PROTOBUF_SPECIFIER,
    (_match, quote: string, specifier: string) =>
      `${quote}${resolve(specifier)}${quote}`,
  );
}

/** `bun` argv that runs `script` with this preload and never auto-installs (#471, #552). */
export function generatedTreeBunArgs(
  script: string,
  ...rest: string[]
): string[] {
  return [
    "--no-install",
    "--preload",
    fileURLToPath(import.meta.url),
    script,
    ...rest,
  ];
}

/** Whether a loaded path is in the generated tree this preload rewrites. */
export function isGeneratedFile(path: string): boolean {
  return GENERATED_FILE.test(path);
}

function resolveFromSdk(specifier: string): string {
  return fileURLToPath(import.meta.resolve(specifier));
}

interface LoadArgs {
  path: string;
}

interface PluginBuilder {
  onLoad(
    options: { filter: RegExp },
    callback: (args: LoadArgs) => { contents: string; loader: "ts" },
  ): void;
}

interface BunRuntime {
  plugin(plugin: { name: string; setup(builder: PluginBuilder): void }): void;
}

function isBunRuntime(value: unknown): value is BunRuntime {
  return (
    typeof value === "object" &&
    value !== null &&
    typeof Reflect.get(value, "plugin") === "function"
  );
}

const bun: unknown = Reflect.get(globalThis, "Bun");
if (isBunRuntime(bun)) {
  bun.plugin({
    name: "sentinel-generated-protobuf",
    setup(builder) {
      builder.onLoad({ filter: GENERATED_FILE }, (args) => ({
        contents: rewriteProtobufSpecifiers(
          readFileSync(args.path, "utf8"),
          resolveFromSdk,
        ),
        loader: "ts",
      }));
    },
  });
}
