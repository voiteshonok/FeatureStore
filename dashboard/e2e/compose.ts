import { execFile } from "node:child_process";
import path from "node:path";

const root = path.resolve(process.cwd(), "..");

/** Rotate cards so one open alert per rule+entity does not suppress later bursts. */
let burstCardIndex = 0;

export function compose(args: string[]): Promise<string> {
  return new Promise((resolve, reject) => {
    execFile(
      "docker",
      ["compose", "-f", "infra/docker-compose.yml", ...args],
      { cwd: root },
      (error, stdout, stderr) => {
        if (error) {
          reject(new Error(stderr || stdout || error.message));
          return;
        }
        resolve(stdout);
      },
    );
  });
}

/** Redis stop/start drops SCRIPT LOAD hashes; recreate workers after Redis is healthy. */
export async function healOnline(): Promise<void> {
  await compose(["start", "redis"]).catch(() => "");
  await compose(["up", "-d", "--wait", "redis"]);
  await compose([
    "up",
    "-d",
    "--force-recreate",
    "--no-deps",
    "--wait",
    "features-worker",
    "features-api",
  ]);
}

export async function burstCard(): Promise<void> {
  await healOnline();
  const cardIndex = String(burstCardIndex % 50);
  burstCardIndex += 1;
  const stdout = await compose([
    "--profile",
    "sim",
    "run",
    "--rm",
    "simulator",
    "burst",
    "--card-index",
    cardIndex,
    "--count",
    "12",
    "--seed",
    "42",
    "--url",
    "http://ingestion:8000",
  ]);
  const line = stdout
    .trim()
    .split("\n")
    .reverse()
    .find((row) => row.startsWith("{"));
  const stats = JSON.parse(line ?? "{}") as { accepted?: number };
  if (!stats.accepted) {
    throw new Error(`burst accepted nothing: ${stdout}`);
  }
}
