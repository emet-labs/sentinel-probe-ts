// Credential-free release preflight for the standalone public mirror. npm's
// tarball is the candidate input; a fresh project must be able to use it with
// Node and TypeScript before any registry upload is considered.
import { createHash } from "node:crypto";
import {
  mkdtempSync,
  mkdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { spawnSync } from "node:child_process";

function run(command, args, cwd) {
  const result = spawnSync(command, args, {
    cwd,
    encoding: "utf8",
    stdio: "pipe",
    env: { ...process.env, ...npmEnv },
  });
  if (result.status !== 0) {
    throw new Error(
      `${command} ${args.join(" ")} failed:\n${result.stdout}${result.stderr}`,
    );
  }
  return result.stdout;
}

const root = process.cwd();
const metadata = JSON.parse(readFileSync(join(root, "package.json"), "utf8"));
if (
  metadata.name !== "@sentinel/probe-sdk" ||
  metadata.license !== "MPL-2.0" ||
  metadata.private === true ||
  !/^\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?$/.test(metadata.version) ||
  metadata.main !== "./dist/src/index.js" ||
  metadata.types !== "./dist/src/index.d.ts" ||
  !Array.isArray(metadata.files) ||
  metadata.files.join(",") !== "dist"
) {
  throw new Error(
    "mirror package metadata is not ready for public npm distribution",
  );
}

const temp = mkdtempSync(join(tmpdir(), "sentinel-probe-ts-package-"));
writeFileSync(join(temp, "empty.npmrc"), "");
const npmEnv = {
  npm_config_cache: join(temp, "npm-cache"),
  npm_config_userconfig: join(temp, "empty.npmrc"),
  npm_config_registry: "https://registry.npmjs.org/",
};
try {
  const packed = JSON.parse(
    run(
      "npm",
      ["pack", "--json", "--ignore-scripts", "--pack-destination", temp],
      root,
    ),
  );
  if (packed.length !== 1 || packed[0].version !== metadata.version) {
    throw new Error(
      "npm pack did not produce exactly the requested package version",
    );
  }
  const paths = new Set(packed[0].files.map((file) => file.path));
  for (const required of [
    "package.json",
    "LICENSE",
    "README.md",
    "dist/src/index.js",
    "dist/src/index.d.ts",
    "dist/generated/sentinel/model/v1/common_pb.js",
  ]) {
    if (!paths.has(required)) throw new Error(`npm tarball omits ${required}`);
  }
  for (const path of paths) {
    if (
      !["package.json", "LICENSE", "README.md"].includes(path) &&
      !path.startsWith("dist/")
    ) {
      throw new Error(`npm tarball contains unexpected path ${path}`);
    }
  }

  const tarball = join(temp, packed[0].filename);
  const sha256 = createHash("sha256")
    .update(readFileSync(tarball))
    .digest("hex");
  const consumer = join(temp, "consumer");
  mkdirSync(consumer);
  writeFileSync(
    join(consumer, "package.json"),
    '{"private":true,"type":"module"}\n',
  );
  run(
    "npm",
    ["install", "--ignore-scripts", "--no-audit", "--no-fund", tarball],
    consumer,
  );
  const installed = JSON.parse(
    readFileSync(
      join(consumer, "node_modules/@sentinel/probe-sdk/package.json"),
      "utf8",
    ),
  );
  if (installed.version !== metadata.version)
    throw new Error("installed package version drifted");
  run(
    "node",
    [
      "--input-type=module",
      "-e",
      'import { ProbeClient, createProbeTracer, enforcementGate } from "@sentinel/probe-sdk"; if (![ProbeClient, createProbeTracer, enforcementGate].every((value) => typeof value === "function")) process.exit(1);',
    ],
    consumer,
  );

  writeFileSync(
    join(consumer, "smoke.mts"),
    'import { ProbeClient, createProbeTracer, enforcementGate } from "@sentinel/probe-sdk";\nvoid ProbeClient; void createProbeTracer; void enforcementGate;\n',
  );
  run(
    resolve(root, "node_modules/.bin/tsc"),
    [
      "--noEmit",
      "--skipLibCheck",
      "--module",
      "NodeNext",
      "--moduleResolution",
      "NodeNext",
      "--target",
      "ES2022",
      "smoke.mts",
    ],
    consumer,
  );
  console.log(
    JSON.stringify({ name: metadata.name, version: metadata.version, sha256 }),
  );
} finally {
  rmSync(temp, { recursive: true, force: true });
}
