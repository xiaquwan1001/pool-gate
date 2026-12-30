/** 监听与进程退出语义固定；热切换仅替换逐请求的处理器。 */
import http from "node:http";
import type { GatewayServer } from "./server.ts";

export function createListener(handle: http.RequestListener, auditSnapshot: GatewayServer["auditSnapshot"]): GatewayServer {
	const server = http.createServer(handle);
	server.keepAliveTimeout = 65_000;
	return {
		server,
		auditSnapshot,
		host: "",
		port: 0,
		close(graceMs = 1000) {
			return new Promise<void>((resolve) => {
				let settled = false;
				let timer: NodeJS.Timeout | null = null;
				const done = () => {
					if (settled) return;
					settled = true;
					if (timer) clearTimeout(timer);
					resolve();
				};
				try {
					server.close(done);
				} catch {
					done();
					return;
				}
				// 立即断开空闲 keep-alive 连接；仅给在途请求很短的收尾窗口，
				// 超时后强制关闭剩余连接，避免重启时端口被旧进程长期占用（此前会挂 ~90s）。
				server.closeIdleConnections?.();
				const waitMs = Number.isFinite(graceMs) && graceMs >= 0 ? graceMs : 1000;
				timer = setTimeout(() => {
					server.closeAllConnections?.();
					done();
				}, waitMs);
				timer.unref?.();
			});
		},
	};
}
