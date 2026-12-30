/** 只依赖固定外壳。安装目录的数据面损坏时，CLI 仍能联系旧进程回滚。 */
import fs from "node:fs";
import http from "node:http";
import path from "node:path";
import { pidPath, stateDir } from "./paths.ts";

export function controlPath(pid: number, create = false): string {
	if (!Number.isSafeInteger(pid) || pid <= 0) throw new Error("missing_pid");
	const dir = path.resolve(stateDir(), "reload");
	const socket = path.join(dir, `${pid}.sock`);
	if (create) fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
	const stat = fs.lstatSync(dir);
	// 预留就绪探针后缀；不要让平台静默截短 Unix socket 路径。
	if (!stat.isDirectory() || stat.uid !== process.getuid?.() || (stat.mode & 0o077) ||
		Buffer.byteLength(socket + ".check") > 103) throw new Error("unsafe_control_directory");
	return socket;
}

export function localRequest(socketPath: string, method: string, url: string, timeout: number): Promise<{ status?: number; body: string }> {
	return new Promise((resolve, reject) => {
		const req = http.request({ socketPath, method, path: url, agent: false, signal: AbortSignal.timeout(timeout) }, res => {
			const chunks: Buffer[] = [];
			res.on("data", data => chunks.push(data));
			res.on("error", reject);
			res.on("end", () => resolve({ status: res.statusCode, body: Buffer.concat(chunks).toString("utf8") }));
		});
		req.on("error", reject);
		req.end();
	});
}

export async function cmdReload(args: string[]): Promise<number> {
	if (args.length > 1 || (args.length && args[0] !== "--rollback")) {
		console.error("用法：pool-gate reload [--rollback]");
		return args.length === 1 && ["-h", "--help"].includes(args[0]) ? 0 : 2;
	}
	const op = args.length ? "rollback" : "reload";
	try {
		// 不向 pid 发送信号；旧网关没有套接字时安全失败。
		const { pid } = JSON.parse(fs.readFileSync(pidPath(), "utf8"));
		const { status, body: result } = await localRequest(controlPath(pid), "POST", `/${op}`, 12_000);
		if (status === 409 && /^[a-z_]{1,48}$/.test(result)) {
			console.error(`[pool-gate] code ${op} rejected: ${result}`);
			return 1;
		}
		if (status !== 200 || !/^(?:unchanged [a-f0-9]{12}|(?:reload|rollback) [a-f0-9]{12} -> [a-f0-9]{12})$/.test(result)) {
			throw new Error("bad_control_response");
		}
		console.log(`[pool-gate] code ${result}`);
		return 0;
	} catch {
		console.error(`[pool-gate] ${op} 未确认成功；检查网关版本、控制套接字和服务日志。`);
		return 1;
	}
}
