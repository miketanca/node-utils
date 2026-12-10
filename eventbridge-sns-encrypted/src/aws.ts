import { execFileSync } from "node:child_process";

export const region = process.env.AWS_REGION ?? process.env.AWS_DEFAULT_REGION ?? "us-east-2";

export function aws<T = unknown>(...args: string[]): T {
  const result = execFileSync("aws", [...args, "--region", region, "--output", "json", "--no-cli-pager"], {
    encoding: "utf8", stdio: ["ignore", "pipe", "inherit"],
  });
  return (result.trim() ? JSON.parse(result) : undefined) as T;
}

export function awsRun(...args: string[]): void {
  execFileSync("aws", [...args, "--region", region, "--no-cli-pager"], { stdio: "inherit" });
}

export function outputs(): Record<string, string> {
  const result = aws<{ Stacks: { Outputs: { OutputKey: string; OutputValue: string }[] }[] }>(
    "cloudformation", "describe-stacks", "--stack-name", "EventBridgeSnsDemo",
  );
  return Object.fromEntries(result.Stacks[0].Outputs.map(item => [item.OutputKey, item.OutputValue]));
}
