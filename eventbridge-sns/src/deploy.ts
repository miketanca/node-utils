import { execFileSync } from "node:child_process";
import { mkdir, writeFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import { resolve } from "node:path";
import { build } from "esbuild";
import { createTemplate, PREFIX } from "./infrastructure.js";

const root = fileURLToPath(new URL("..", import.meta.url));
const region = process.env.AWS_REGION ?? process.env.AWS_DEFAULT_REGION ?? "us-east-2";
const result = await build({
  entryPoints: [resolve(root, "src", "archive-handler.ts")],
  bundle: true, platform: "node", target: "node22", format: "cjs",
  external: ["@aws-sdk/client-s3"], write: false, minify: true,
});
const code = result.outputFiles[0]?.text;
if (!code) throw new Error("Lambda build produced no code");
await mkdir(resolve(root, "dist"), { recursive: true });
const template = resolve(root, "dist", "template.json");
const body = JSON.stringify(createTemplate(code));
if (Buffer.byteLength(body) > 51200) {
  throw new Error("Template exceeds CloudFormation's 51,200-byte direct upload limit");
}
await writeFile(template, body);
const aws = (...args: string[]) => execFileSync("aws", [...args, "--region", region, "--no-cli-pager"], {
  stdio: "inherit",
});
aws("cloudformation", "validate-template", "--template-body", `file://${template}`);
aws("cloudformation", "deploy", "--stack-name", PREFIX, "--template-file", template,
  "--capabilities", "CAPABILITY_NAMED_IAM", "--no-fail-on-empty-changeset",
  "--tags", `Pipeline=${PREFIX}`);
aws("cloudformation", "describe-stacks", "--stack-name", PREFIX, "--query", "Stacks[0].Outputs");
