import os from "node:os";
import path from "node:path";

export function homeDir(): string {
	return process.env.HOME || os.homedir();
}

export function configPath(env: NodeJS.ProcessEnv = process.env): string {
	return env.POOL_SIGNAL_CONFIG || path.join(homeDir(), ".config", "pool-signal", "keys.json");
}

export function stateDir(env: NodeJS.ProcessEnv = process.env): string {
	return env.POOL_SIGNAL_STATE_DIR || path.join(homeDir(), ".local", "state", "pool-signal");
}

export function signalPath(env: NodeJS.ProcessEnv = process.env): string {
	return path.join(stateDir(env), "signal.json");
}

export function cachePath(env: NodeJS.ProcessEnv = process.env): string {
	return env.POOL_SIGNAL_CACHE || path.join(homeDir(), ".cache", "pool-signal", "buckets.json");
}

export function sessionKeysPath(env: NodeJS.ProcessEnv = process.env): string {
	return env.POOL_SIGNAL_SESSION_KEYS || path.join(stateDir(env), "session-keys.json");
}

export function pidPath(env: NodeJS.ProcessEnv = process.env): string {
	return path.join(stateDir(env), "gateway.pid");
}
