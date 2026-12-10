import { mkdir, writeFile } from "node:fs/promises";
import { resolve } from "node:path";
import { build } from "esbuild";
import { aws, awsRun, outputs } from "./aws.js";
import { createTemplate, pipelineName } from "./template.js";

const identity = aws<{ Arn: string }>("sts", "get-caller-identity");
if (!identity.Arn.includes(":user/") && !identity.Arn.endsWith(":root")) {
  throw new Error("Deploy using a stable IAM user ARN; temporary assumed-role session ARNs cannot administer the CMKs");
}
const bundle = await build({
  entryPoints: ["src/writer.ts"], bundle: true, platform: "node", target: "node24",
  format: "cjs", write: false, minify: true, external: ["@aws-sdk/client-s3"],
});
await mkdir("dist", { recursive: true });
const path = resolve("dist", "template.json");
await writeFile(path, JSON.stringify(createTemplate(bundle.outputFiles[0].text, identity.Arn), null, 2));
aws("cloudformation", "validate-template", "--template-body", `file://${path}`);
awsRun("cloudformation", "deploy", "--stack-name", pipelineName, "--template-file", path,
  "--capabilities", "CAPABILITY_NAMED_IAM", "--no-fail-on-empty-changeset");
console.log(JSON.stringify(outputs(), null, 2));
