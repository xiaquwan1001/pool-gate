import { spawnSync } from "node:child_process";

/** 配置里引用 keyring 的写法：`keyring:<service>/<account>`，明文不落 keys.json。 */
export const KEYRING_PREFIX = "keyring:";
export const DEFAULT_KEYRING_SERVICE = "pool-gate";

export interface KeyringRef {
	service: string;
	account: string;
}

export function keyringRef(service: string, account: string): string {
	return `${KEYRING_PREFIX}${service}/${account}`;
}

export function parseKeyringRef(value: unknown): KeyringRef | null {
	if (typeof value !== "string" || !value.startsWith(KEYRING_PREFIX)) return null;
	const body = value.slice(KEYRING_PREFIX.length);
	const idx = body.indexOf("/");
	if (idx <= 0 || idx === body.length - 1) return null;
	return { service: body.slice(0, idx), account: body.slice(idx + 1) };
}

function runSecretTool(args: string[], input?: string, timeoutMs = 5000) {
	return spawnSync("secret-tool", args, {
		input,
		encoding: "utf8",
		timeout: timeoutMs,
		stdio: ["pipe", "pipe", "pipe"],
	});
}

/** secret-tool 读写系统 keyring（libsecret / Secret Service）。 */
export function keyringLookup(ref: KeyringRef): string | null {
	const res = runSecretTool(["lookup", "service", ref.service, "account", ref.account]);
	if (res.error || res.status !== 0) return null;
	const value = String(res.stdout ?? "").replace(/\r?\n$/, "");
	return value || null;
}

export function keyringClear(ref: KeyringRef): boolean {
	const res = runSecretTool(["clear", "service", ref.service, "account", ref.account]);
	return !res.error && res.status === 0;
}

export function keyringStore(ref: KeyringRef, secret: string, label?: string): boolean {
	if (!secret) return false;
	// 先清同属性旧条目，避免 lookup 命中旧 secret
	keyringClear(ref);
	const res = runSecretTool(
		["store", `--label=${label ?? `pool-gate key ${ref.account}`}`, "service", ref.service, "account", ref.account],
		`${secret}\n`,
	);
	return !res.error && res.status === 0;
}
